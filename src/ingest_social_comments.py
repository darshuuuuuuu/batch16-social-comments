# ######################################################################
# #  Program     : ingest_social_comments.py                           #
# #  Task        : Batch 16 - Python Task 9                            #
# #  Purpose     : Ingest, clean and load YouTube comments             #
# #  Author      : Darshana.K                                          #
# #  Mentor      : MadhanPrasad Mathivanan                             #
# #  Date        : 27-12-2026                                          #
# #  Input       : config/settings.ini, YouTube Data API v3            #
# #  Output      : stg_social_comments, raw JSON, quarantine CSV, log  #
# #  Run         : python src/ingest_social_comments.py                #
# ######################################################################

# ######################################################################
# #                     PSEUDOCODE (ENTIRE SCRIPT)                     #
# ######################################################################
# BEGIN
#   PART A - SETUP
#     READ settings.ini
#     CREATE output, logs and data folders
#     SEND log messages to console and log file
#     CONNECT to PostgreSQL (use SQLite if unavailable)
#     RUN the create-table SQL
#   PART B - EXTRACTION
#     LIMIT max_records to the range 50..100
#     BUILD the YouTube client
#     WHILE records < max_records
#         REQUEST one page of comments
#         STORE the items and LOG the call
#         STOP if there is no next page
#         WAIT a random delay
#     SAVE raw JSON
#   PART C - CLEANSING AND QUARANTINE
#     CONVERT items to a DataFrame
#     CLEAN text, author names and dates
#     COUNT and DROP duplicate comment IDs
#     COUNT words
#     MOVE empty or short comments to the quarantine CSV
#   PART D - FEATURES, LOAD AND AUDIT
#     COMPUTE char_count and keyword_flag
#     IN ONE TRANSACTION delete old batch and insert new rows
#     CHECK fetched == loaded + quarantined + duplicates
# END

# ######################################################################
# #                              IMPORTS                               #
# ######################################################################
import configparser                                  # reads settings.ini
import html                                          # decodes &amp; style codes
import json                                          # saves raw API data
import logging                                       # writes log messages
import random                                        # picks random delays
import re                                            # regular expressions
import sys                                           # console stream and exit
import time                                          # pauses between requests
from pathlib import Path                             # handles file paths

import pandas as pd                                  # tabular processing
from googleapiclient.discovery import build          # YouTube API client
from googleapiclient.errors import HttpError         # YouTube API errors
from sqlalchemy import create_engine, text           # database tools
from sqlalchemy.engine import URL                    # safe connection URL
from sqlalchemy.exc import SQLAlchemyError           # database errors

BASE_DIR = Path(__file__).resolve().parent.parent    # project root folder
CONFIG_FILE = BASE_DIR / "config" / "settings.ini"   # settings file path

# ######################################################################
# #                 PART A : CONFIG, LOGGING, DATABASE                 #
# ######################################################################
def load_config():                                   # load the settings
    config = configparser.ConfigParser()             # create the parser
    if not config.read(CONFIG_FILE, encoding="utf-8"):  # file not found
        raise FileNotFoundError(f"Missing {CONFIG_FILE}")  # stop with message
    return config                                    # return settings


def setup_logging(config):                           # prepare logging
    log_file = BASE_DIR / config["paths"]["log_file"]  # log file path
    for folder in (log_file.parent, BASE_DIR / "output", BASE_DIR / "data"):  # each folder
        folder.mkdir(parents=True, exist_ok=True)    # create if missing
    logging.basicConfig(                             # configure logger
        level=logging.INFO,                          # INFO and above
        format="%(asctime)s | %(levelname)s | %(message)s",  # required format
        handlers=[                                   # two destinations
            logging.StreamHandler(sys.stdout),       # console
            logging.FileHandler(log_file, encoding="utf-8"),  # log file
        ],                                           # end of handlers
    )                                                # end of setup
    logging.info("Initialized ingestion pipeline. Configuration loaded from config/settings.ini")  # start message


def init_database(config):                           # connect and create table
    db = config["database"]                          # database settings
    url = URL.create(                                # build connection URL
        "postgresql+psycopg2",                       # database driver
        username=db["user"],                         # user name
        password=db["password"],                     # password
        host=db["host"],                             # server name
        port=int(db["port"]),                        # port number
        database=db["dbname"],                       # database name
    )                                                # end of URL
    try:                                             # try PostgreSQL
        engine = create_engine(url)                  # make the engine
        with engine.connect():                       # test the connection
            logging.info("Connected to PostgreSQL.")  # report success
    except SQLAlchemyError as error:                 # connection failed
        logging.warning("PostgreSQL unavailable, using SQLite: %s", error)  # explain why
        engine = create_engine(f"sqlite:///{BASE_DIR / 'data' / 'social_ops.db'}")  # fallback
    schema = (BASE_DIR / config["paths"]["sql_init_file"]).read_text(encoding="utf-8")  # read SQL
    with engine.begin() as conn:                     # auto-commit block
        conn.execute(text(schema))                   # create the table
    logging.info("Initialized schema via %s", config["paths"]["sql_init_file"])  # confirm
    return engine                                    # return the engine


# ######################################################################
# #                    PART B : YOUTUBE EXTRACTION                     #
# ######################################################################
def extract_comments(config):                        # fetch the comments
    settings = config["extraction"]                  # extraction settings
    max_records = max(50, min(100, settings.getint("max_records")))  # keep 50..100
    video_id = settings["target_id"]                 # video to read
    logging.info("Extraction started. Target: %s | Target ID: %s | Max Cap: %d",  # message
                 settings["source_platform"], video_id, max_records)  # message values
    youtube = build("youtube", "v3", developerKey=settings["youtube_api_key"])  # API client
    items, token, calls = [], None, 0                # results, page, counter
    while len(items) < max_records:                  # until enough records
        response = youtube.commentThreads().list(    # request one page
            part="snippet",                          # comment details
            videoId=video_id,                        # chosen video
            maxResults=min(25, max_records - len(items)),  # page size
            pageToken=token,                         # which page
        ).execute()                                  # send the request
        calls += 1                                   # count the call
        items.extend(response.get("items", []))      # keep the comments
        logging.info("API call %d done. Records so far: %d", calls, len(items))  # track usage
        token = response.get("nextPageToken")        # next page marker
        if not token:                                # no more pages
            break                                    # leave the loop
        time.sleep(random.uniform(settings.getfloat("min_delay_sec"),  # shortest wait
                                  settings.getfloat("max_delay_sec")))  # longest wait
    logging.info("Extraction complete. Fetched %d raw payload records across %d network requests.",  # message
                 len(items), calls)                  # message values
    raw_file = BASE_DIR / config["paths"]["raw_json_file"]  # raw file path
    raw_file.write_text(json.dumps(items, ensure_ascii=False, indent=2), encoding="utf-8")  # save raw
    logging.info("Raw snapshot saved to %s", config["paths"]["raw_json_file"])  # confirm
    return items                                     # return raw records


# ######################################################################
# #               PART C : CLEANSING AND QUARANTINE                    #
# ######################################################################
def clean_text(value):                               # clean one comment
    value = re.sub(r"<[^>]+>", " ", str(value or ""))  # remove HTML tags
    value = re.sub(r"https?://\S+|www\.\S+", " ", value)  # remove links
    value = html.unescape(value)                     # decode HTML codes
    value = re.sub(r"[\x00-\x08\x0e-\x1f\x7f]", "", value)  # remove control chars
    return re.sub(r"\s+", " ", value).strip()        # tidy the spaces


def transform(items, config):                        # clean and validate
    settings = config["extraction"]                  # extraction settings
    rows = []                                        # empty row list
    for item in items:                               # each raw record
        top = item["snippet"]["topLevelComment"]     # main comment
        data = top["snippet"]                        # comment details
        rows.append({                                # add one row
            "comment_id": top["id"],                 # unique ID
            "source_platform": settings["source_platform"],  # platform
            "source_target_id": settings["target_id"],  # video ID
            "author_name": data.get("authorDisplayName", ""),  # author
            "rating": None,                          # YouTube has no rating
            "comment_date": data.get("publishedAt"),  # published time
            "raw_text": data.get("textDisplay", ""),  # original text
        })                                           # end of row
    df = pd.DataFrame(rows)                          # make DataFrame
    df["cleaned_text"] = df["raw_text"].map(clean_text).str.normalize("NFKC")  # clean text
    df["author_name"] = df["author_name"].fillna("").str.strip().str[:150]  # trim names
    df["author_name"] = df["author_name"].replace("", "ANONYMOUS")  # fill blanks
    dates = pd.to_datetime(df["comment_date"], errors="coerce", utc=True, format="mixed")  # parse
    df["comment_date"] = dates.dt.date.astype(object).where(dates.notna(), None)  # date only

    duplicate_mask = df.duplicated(subset="comment_id", keep="first")  # find repeats
    duplicates = int(duplicate_mask.sum())           # count repeats
    df = df[~duplicate_mask].copy()                  # keep first copies

    df["word_count"] = df["cleaned_text"].str.split().str.len()  # count words
    df["rejection_reason"] = ""                      # default: valid
    short = df["word_count"] < config.getint("preprocessing", "min_word_count")  # too short
    df.loc[short, "rejection_reason"] = "TOO_SHORT_SPAM"  # mark short rows
    df.loc[df["cleaned_text"] == "", "rejection_reason"] = "EMPTY_TEXT"  # mark empty rows

    bad = df[df["rejection_reason"] != ""]           # rejected rows
    good = df[df["rejection_reason"] == ""].copy()   # valid rows
    columns = ["comment_id", "source_platform", "author_name", "raw_text", "rejection_reason"]  # CSV layout
    bad[columns].to_csv(BASE_DIR / config["paths"]["quarantine_csv"], index=False, encoding="utf-8")  # save
    logging.info("Data quality check complete: %d duplicates dropped, %d records routed to quarantine.",  # message
                 duplicates, len(bad))               # message values
    return good, len(bad), duplicates                # return results


# ######################################################################
# #              PART D : FEATURES, LOAD AND RECONCILIATION            #
# ######################################################################
def add_features(df, config):                        # derived columns
    raw = config["preprocessing"]["flag_keywords"]   # keyword string
    words = [re.escape(w.strip()) for w in raw.split(",") if w.strip()]  # keyword list
    df["char_count"] = df["cleaned_text"].str.len()  # count characters
    df["keyword_flag"] = False                       # default flag
    if words:                                        # keywords exist
        df["keyword_flag"] = df["cleaned_text"].str.contains("|".join(words), case=False)  # search
    return df.drop(columns=["raw_text", "rejection_reason"])  # table columns only


def load_data(df, engine, config):                   # write to database
    key = {"p": config["extraction"]["source_platform"],  # platform value
           "t": config["extraction"]["target_id"]}   # video value
    where = "WHERE source_platform = :p AND source_target_id = :t"  # batch filter
    with engine.begin() as conn:                     # one transaction
        conn.execute(text(f"DELETE FROM stg_social_comments {where}"), key)  # remove old batch
        df.to_sql("stg_social_comments", conn, if_exists="append", index=False)  # insert rows
        loaded = conn.execute(text(f"SELECT COUNT(*) FROM stg_social_comments {where}"), key).scalar()  # verify
    logging.info("Successfully loaded %d cleansed records into stg_social_comments.", loaded)  # confirm
    return loaded                                    # return row count


def reconcile(fetched, loaded, quarantined, duplicates):  # audit the counts
    status = "BALANCED" if fetched == loaded + quarantined + duplicates else "UNBALANCED"  # compare
    logging.info("Audit Reconciliation: Fetched (%d) == Loaded (%d) + Quarantined (%d) + "  # message
                 "Duplicates (%d). Status: %s",      # message end
                 fetched, loaded, quarantined, duplicates, status)  # message values


# ######################################################################
# #                            MAIN PROGRAM                            #
# ######################################################################
def main():                                          # run the pipeline
    config = load_config()                           # load settings
    setup_logging(config)                            # start logging
    try:                                             # guard the run
        engine = init_database(config)               # Part A
        items = extract_comments(config)             # Part B
        if not items:                                # nothing fetched
            logging.warning("No comments found. Try another video.")  # advise
            return                                   # stop here
        good, quarantined, duplicates = transform(items, config)  # Part C
        good = add_features(good, config)            # Part D features
        loaded = load_data(good, engine, config)     # Part D load
        reconcile(len(items), loaded, quarantined, duplicates)  # Part D audit
    except HttpError as error:                       # YouTube error
        logging.error("YouTube API error %s: %s", error.resp.status, error.reason)  # hides key
        sys.exit(1)                                  # exit as failed
    except Exception:                                # any other error
        logging.exception("Pipeline failed.")        # log full details
        sys.exit(1)                                  # exit as failed


if __name__ == "__main__":                           # run directly only
    main()                                           # start the program