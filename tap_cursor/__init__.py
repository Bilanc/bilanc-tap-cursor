import os
import json
import collections
import requests
import singer
import argparse
import time
from singer import bookmarks, metrics, metadata

from tap_cursor import nango
from datetime import datetime, timedelta

session = requests.Session()
logger = singer.get_logger()

BASE_URL: str = "https://api.cursor.com"

# set default timeout of 300 seconds
REQUEST_TIMEOUT = 300

# Cursor answers 429 with a Retry-After header once a team goes over an
# endpoint's per-minute limit, so a request is repeated rather than given up on.
MAX_REQUEST_ATTEMPTS = 6
MAX_RETRY_WAIT_SECONDS = 120

REQUIRED_CONFIG_KEYS = ["start_date"]

KEY_PROPERTIES = {
    "daily_usage": ["date", "email"],
    "usage_events": ["timestamp", "userEmail"],
    "ai_commit_metrics": ["commitHash", "createdAt"],
}

SUB_STREAMS = {}

class DependencyException(Exception):
    pass

class CursorException(Exception):
    pass

class BadCredentialsException(CursorException):
    pass

def translate_state(state, catalog):
    nested_dict = lambda: collections.defaultdict(nested_dict)
    new_state = nested_dict()

    for stream in catalog["streams"]:
        stream_name = stream["tap_stream_id"]
        if bookmarks.get_bookmark(state, stream_name, "since"):
            new_state["bookmarks"][stream_name]["since"] = (
                bookmarks.get_bookmark(state, stream_name, "since")
            )

    return new_state

def get_bookmark(state, stream_name, bookmark_key, start_date):
    stream_dict = bookmarks.get_bookmark(state, stream_name, bookmark_key)
    if stream_dict:
        return stream_dict
    if start_date:
        return start_date
    return None

def get_stream_from_catalog(stream_id, catalog):
    for stream in catalog["streams"]:
        if stream["tap_stream_id"] == stream_id:
            return stream
    return None

def validate_dependencies(selected_stream_ids):
    errs = []
    msg_tmpl = (
        "Unable to extract '{0}' data, "
        "to receive '{0}' data, you also need to select '{1}'."
    )

    for main_stream, sub_streams in SUB_STREAMS.items():
        if main_stream not in selected_stream_ids:
            for sub_stream in sub_streams:
                if sub_stream in selected_stream_ids:
                    errs.append(msg_tmpl.format(sub_stream, main_stream))

    if errs:
        raise DependencyException(" ".join(errs))


def write_metadata(mdata, values, breadcrumb):
    mdata.append({"metadata": values, "breadcrumb": breadcrumb})

def get_abs_path(path):
    return os.path.join(os.path.dirname(os.path.realpath(__file__)), path)

def populate_metadata(schema_name, schema):
    mdata = metadata.new()
    # mdata = metadata.write(mdata, (), 'forced-replication-method', KEY_PROPERTIES[schema_name])
    mdata = metadata.write(
        mdata, (), "table-key-properties", KEY_PROPERTIES[schema_name]
    )

    for field_name in schema["properties"].keys():
        if field_name in KEY_PROPERTIES[schema_name]:
            mdata = metadata.write(
                mdata, ("properties", field_name), "inclusion", "automatic"
            )
        else:
            mdata = metadata.write(
                mdata, ("properties", field_name), "inclusion", "available"
            )

    return mdata

def load_schemas():
    schemas = {}

    for filename in os.listdir(get_abs_path("schemas")):
        path = get_abs_path("schemas") + "/" + filename
        file_raw = filename.replace(".json", "")
        with open(path, encoding="utf-8") as file:
            schemas[file_raw] = json.load(file)

    return schemas

def get_catalog():
    raw_schemas = load_schemas()
    streams = []

    for schema_name, schema in raw_schemas.items():

        # get metadata for each field
        mdata = populate_metadata(schema_name, schema)

        # create and add catalog entry
        catalog_entry = {
            "stream": schema_name,
            "tap_stream_id": schema_name,
            "schema": schema,
            "metadata": metadata.to_list(mdata),
            "key_properties": KEY_PROPERTIES[schema_name],
        }
        streams.append(catalog_entry)

    return {"streams": streams}


# return the 'timeout'
def get_request_timeout():
    args = singer.utils.parse_args([])
    # get the value of request timeout from config
    config_request_timeout = args.config.get("request_timeout")

    # only return the timeout value if it is passed in the config and the value is not 0, "0" or ""
    if config_request_timeout and float(config_request_timeout):
        # return the timeout from config
        return float(config_request_timeout)

    # return default timeout
    return REQUEST_TIMEOUT


def is_retryable(status_code):
    return status_code == 429 or status_code >= 500


def get_retry_wait(resp, attempt):
    """
    Seconds to wait before repeating a request: what Cursor asked for in
    Retry-After, otherwise 5s doubling with each attempt.
    """
    try:
        wait = float(resp.headers.get("Retry-After"))
    except (TypeError, ValueError):
        wait = 5 * 2 ** (attempt - 1)
    return min(max(wait, 0), MAX_RETRY_WAIT_SECONDS)


def request_with_retry(source, **request_kwargs):
    """
    Make a request, repeating it while Cursor rate limits it or fails with a
    server error. Returns the last response once it succeeds, fails with an
    error that a retry cannot fix, or the attempts run out.
    """
    for attempt in range(1, MAX_REQUEST_ATTEMPTS + 1):
        with metrics.http_request_timer(source) as timer:
            resp = session.request(timeout=get_request_timeout(), **request_kwargs)
            logger.info("Request received status code %s", resp.status_code)
            timer.tags[metrics.Tag.http_status_code] = resp.status_code

        if not is_retryable(resp.status_code) or attempt == MAX_REQUEST_ATTEMPTS:
            return resp

        wait = get_retry_wait(resp, attempt)
        logger.warning(
            "%s request got %s, retrying in %ss (attempt %s of %s)",
            source, resp.status_code, wait, attempt, MAX_REQUEST_ATTEMPTS,
        )
        time.sleep(wait)


def authed_post(source, url, body, headers={}):
    """
    Make a POST request with JSON body.
    """
    session.headers.update(headers)
    logger.info("Making POST request to %s", url)
    resp = request_with_retry(source, method="post", json=body, url=url)
    if resp.status_code in [404, 409]:
        resp._content = b"{}"  # pylint: disable=protected-access
    return resp


def authed_get(source, url, params=None):
    """
    Make a GET request with Basic Auth (API key as username, empty password).
    Used for the AI Code Tracking API endpoints.
    """
    api_key = session.headers.get("Authorization", "").replace("Bearer ", "")
    logger.info("Making GET request to %s", url)
    return request_with_retry(
        source,
        method="get",
        url=url,
        params=params,
        auth=(api_key, ""),
    )


def get_daily_usage(schema, state, mdata, start_date):
    bookmark_value = get_bookmark(
        state, "daily_usage", "since", start_date
    )
    if bookmark_value:
        current_start = singer.utils.strptime_to_utc(bookmark_value).replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        current_start = singer.utils.strptime_to_utc(start_date).replace(hour=0, minute=0, second=0, microsecond=0)
    
    # Ensure timezone-naive for comparison
    if hasattr(current_start, 'tzinfo') and current_start.tzinfo is not None:
        current_start = current_start.replace(tzinfo=None)
    
    current_date = datetime.now()
    # The bookmark is where this sync's range ended, not when the sync finished:
    # retries can carry a run past midnight, and the next run starts from the
    # bookmark's day.
    synced_until = singer.utils.strftime(singer.utils.now())

    with metrics.record_counter(
        "daily_usage",
    ) as counter:
        # Iterate through 30-day chunks
        while current_start < current_date:
            chunk_end = min(current_start + timedelta(days=29), current_date)
            
            logger.info(f"Fetching daily usage from {current_start} to {chunk_end}")
            
            body = {
                "startDate": int(current_start.timestamp() * 1000),
                "endDate": int(chunk_end.timestamp() * 1000)
            }
            
            response = authed_post("daily_usage", f"{BASE_URL}/teams/daily-usage-data", body)
            
            if response.status_code != 200:
                raise CursorException(
                    f"Failed to fetch daily usage: {response.status_code} - {response.text}"
                )
                
            daily_usages = response.json().get("data", [])
            extraction_time = singer.utils.now()
            
            for daily_usage in daily_usages:
                # Add inserted_at timestamp
                daily_usage['inserted_at'] = singer.utils.strftime(extraction_time)
                try:
                    with singer.Transformer() as transformer:
                        rec = transformer.transform(
                            daily_usage,
                            schema,
                            metadata=metadata.to_map(mdata),
                        )
                except:
                    logger.exception(f"Failed to transform record [{daily_usage}]")
                    raise
                singer.write_record(
                    "daily_usage", rec, time_extracted=extraction_time
                )
                singer.write_bookmark(
                    state,
                    "daily_usage",
                    "since",
                    synced_until,
                )
                counter.increment()
            
            # Move to next chunk
            current_start = chunk_end
            
        return state


def get_usage_events(schema, state, mdata, start_date):
    """
    Fetch usage events from the Cursor API with pagination support.
    Iterates through 30-day chunks and handles page-based pagination.
    """
    bookmark_value = get_bookmark(
        state, "usage_events", "since", start_date
    )
    if bookmark_value:
        current_start = singer.utils.strptime_to_utc(bookmark_value).replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        current_start = singer.utils.strptime_to_utc(start_date).replace(hour=0, minute=0, second=0, microsecond=0)
    
    # Ensure timezone-naive for comparison
    if hasattr(current_start, 'tzinfo') and current_start.tzinfo is not None:
        current_start = current_start.replace(tzinfo=None)
    
    current_date = datetime.now()
    synced_until = singer.utils.strftime(singer.utils.now())
    page_size = 1000

    with metrics.record_counter(
        "usage_events",
    ) as counter:
        # Iterate through 30-day chunks
        while current_start < current_date:
            chunk_end = min(current_start + timedelta(days=29), current_date)
            
            logger.info(f"Fetching usage events from {current_start} to {chunk_end}")
            
            epoch_start_time = int(current_start.timestamp() * 1000)
            epoch_end_time = int(chunk_end.timestamp() * 1000)
            
            # Handle pagination within each chunk
            page = 1
            has_next_page = True
            
            while has_next_page:
                body = {
                    "startDate": epoch_start_time,
                    "endDate": epoch_end_time,
                    "page": page,
                    "pageSize": page_size
                }
                
                logger.info(f"Fetching page {page}")
                response = authed_post("usage_events", f"{BASE_URL}/teams/filtered-usage-events", body)
                
                if response.status_code != 200:
                    raise CursorException(
                        f"Failed to fetch usage events: {response.status_code} - {response.text}"
                    )
                
                response_data = response.json()
                usage_events = response_data.get("usageEvents", [])
                pagination = response_data.get("pagination", {})
                has_next_page = pagination.get("hasNextPage", False)
                extraction_time = singer.utils.now()
                
                for usage_event in usage_events:
                    # userEmail is part of the primary key; bot/automation events
                    # (e.g. Bugbot) come back without a user, as None or "".
                    if not (usage_event.get('userEmail') or '').strip():
                        logger.debug(f"Skipping usage event without userEmail: {usage_event.get('timestamp')}")
                        continue
                    # Add inserted_at timestamp
                    usage_event['inserted_at'] = singer.utils.strftime(extraction_time)
                    try:
                        with singer.Transformer() as transformer:
                            rec = transformer.transform(
                                usage_event,
                                schema,
                                metadata=metadata.to_map(mdata),
                            )
                    except:
                        logger.exception(f"Failed to transform record [{usage_event}]")
                        raise
                    singer.write_record(
                        "usage_events", rec, time_extracted=extraction_time
                    )
                    counter.increment()
                
                page += 1
            
            # Move to next chunk
            current_start = chunk_end
            
        # Update bookmark after processing all events
        singer.write_bookmark(
            state,
            "usage_events",
            "since",
            synced_until,
        )
        return state


def get_ai_commit_metrics(schema, state, mdata, start_date):
    """
    Fetch AI commit metrics from the Cursor AI Code Tracking API.
    Uses GET with Basic Auth and page-based pagination.
    Enterprise-only endpoint — gracefully skips if not available.
    """
    bookmark_value = get_bookmark(
        state, "ai_commit_metrics", "since", start_date
    )
    if bookmark_value:
        current_start = singer.utils.strptime_to_utc(bookmark_value).replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        current_start = singer.utils.strptime_to_utc(start_date).replace(hour=0, minute=0, second=0, microsecond=0)

    # Ensure timezone-naive for comparison
    if hasattr(current_start, 'tzinfo') and current_start.tzinfo is not None:
        current_start = current_start.replace(tzinfo=None)

    current_date = datetime.now()
    synced_until = singer.utils.strftime(singer.utils.now())
    page_size = 500

    with metrics.record_counter(
        "ai_commit_metrics",
    ) as counter:
        # Iterate through 30-day chunks
        while current_start < current_date:
            chunk_end = min(current_start + timedelta(days=29), current_date)

            logger.info(f"Fetching AI commit metrics from {current_start} to {chunk_end}")

            start_date_str = current_start.strftime("%Y-%m-%d")
            end_date_str = chunk_end.strftime("%Y-%m-%d")

            # Handle pagination within each chunk
            page = 1
            has_more = True

            while has_more:
                params = {
                    "startDate": start_date_str,
                    "endDate": end_date_str,
                    "page": page,
                    "pageSize": page_size,
                }

                logger.info(f"Fetching page {page}")
                response = authed_get("ai_commit_metrics", f"{BASE_URL}/analytics/ai-code/commits", params)

                if response.status_code in [401, 403]:
                    resp_json = response.json()
                    if "enterprise" in resp_json.get("message", "").lower():
                        logger.warning(
                            "AI commit metrics endpoint requires an enterprise API key. "
                            "Skipping this stream. Response: %s", resp_json.get("message")
                        )
                        return state
                    logger.error(f"Auth error from AI commit metrics: {response.status_code} - {response.text}")
                    return state

                if response.status_code != 200:
                    raise CursorException(
                        f"Failed to fetch AI commit metrics: {response.status_code} - {response.text}"
                    )

                response_data = response.json()
                items = response_data.get("items", [])
                total_count = response_data.get("totalCount", 0)
                extraction_time = singer.utils.now()

                for item in items:
                    # Add inserted_at timestamp
                    item['inserted_at'] = singer.utils.strftime(extraction_time)
                    try:
                        with singer.Transformer() as transformer:
                            rec = transformer.transform(
                                item,
                                schema,
                                metadata=metadata.to_map(mdata),
                            )
                    except:
                        logger.exception(f"Failed to transform record [{item}]")
                        raise
                    singer.write_record(
                        "ai_commit_metrics", rec, time_extracted=extraction_time
                    )
                    counter.increment()

                # Check if there are more pages
                if page * page_size >= total_count:
                    has_more = False
                else:
                    page += 1

            # Move to next chunk
            current_start = chunk_end

        # Only update bookmark if records were actually processed
        if counter.value > 0:
            singer.write_bookmark(
                state,
                "ai_commit_metrics",
                "since",
                synced_until,
            )
        return state


def do_discover(config):
    catalog = get_catalog()
    # dump catalog
    print(json.dumps(catalog, indent=2))

def get_selected_streams(catalog):
    """
    Gets selected streams.  Checks schema's 'selected'
    first -- and then checks metadata, looking for an empty
    breadcrumb and mdata with a 'selected' entry
    """
    selected_streams = []
    for stream in catalog["streams"]:
        stream_metadata = stream["metadata"]
        if stream["schema"].get("selected", False):
            selected_streams.append(stream["tap_stream_id"])
        else:
            for entry in stream_metadata:
                # stream metadata will have empty breadcrumb
                if not entry["breadcrumb"] and entry["metadata"].get("selected", None):
                    selected_streams.append(stream["tap_stream_id"])

    return selected_streams

def do_sync(config, state, catalog):
    api_key = config["api_key"]
    # Bitbucket only uses Bearer token authentication
    session.headers.update({"Authorization": "Bearer " + api_key})

    start_date = config["start_date"] if "start_date" in config else None
    # get selected streams, make sure stream dependencies are met
    selected_stream_ids = get_selected_streams(catalog)
    validate_dependencies(selected_stream_ids)

    state = translate_state(state, catalog)
    singer.write_state(state)

    # pylint: disable=too-many-nested-blocks
    for stream in catalog["streams"]:
        stream_id = stream["tap_stream_id"]
        stream_schema = stream["schema"]
        mdata = stream["metadata"]
        # if it is a "sub_stream", it will be sync'd by its parent
        if not SYNC_FUNCTIONS.get(stream_id):
            continue
        # if stream is selected, write schema and sync
        if stream_id in selected_stream_ids:
            singer.write_schema(stream_id, stream_schema, stream["key_properties"])
            # get sync function and any sub streams
            sync_func = SYNC_FUNCTIONS[stream_id]
            sub_stream_ids = SUB_STREAMS.get(stream_id, None)
            # sync stream
            if not sub_stream_ids:
                state = sync_func(stream_schema, state, mdata, start_date)
            # handle streams with sub streams
            else:
                stream_schemas = {stream_id: stream_schema}
                stream_mdata = {stream_id: mdata}
                # get and write selected sub stream schemas
                for sub_stream_id in sub_stream_ids:
                    if sub_stream_id in selected_stream_ids:
                        sub_stream = get_stream_from_catalog(sub_stream_id, catalog)
                        stream_schemas[sub_stream_id] = sub_stream["schema"]
                        stream_mdata[sub_stream_id] = sub_stream["metadata"]
                        singer.write_schema(
                            sub_stream_id,
                            sub_stream["schema"],
                            sub_stream["key_properties"],
                        )
                # sync stream and it's sub streams
                state = sync_func(
                    stream_schemas, state, stream_mdata, start_date
                )
            singer.write_state(state)


SYNC_FUNCTIONS = {
    "daily_usage": get_daily_usage,
    "usage_events": get_usage_events,
    "ai_commit_metrics": get_ai_commit_metrics,
}

@singer.utils.handle_top_exception(logger)
def main():
    global config_path

    # Store config path for later use
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=str, default="config.json")
    path_args, unknown = parser.parse_known_args()
    config_path = path_args.config

    args = singer.utils.parse_args(REQUIRED_CONFIG_KEYS)

    if nango.uses_nango(args.config):
        args.config["api_key"] = nango.nango_api_key(args.config)

    if not args.config.get("api_key"):
        if os.getenv("CURSOR_API_KEY") is not None:
            args.config["api_key"] = os.getenv("CURSOR_API_KEY")
        else:
            raise BadCredentialsException(
                "No API key provided."
            )
    
    if args.discover:
        do_discover(args.config)
    else:
        if args.properties:
            catalog = args.properties
        elif args.catalog:
            catalog = args.catalog.to_dict()
        else:
            catalog = get_catalog()

        do_sync(args.config, args.state, catalog)

if __name__ == '__main__':
    main()