import os.path
import requests
from datetime import datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo
import pymysql
import logging
import pickle

import secret as s


# TODO
# push to git
# 2027-01-01



# in case of stand-alone run
developing = s.settings()
# path for local database
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# CFG
url_today = "https://spotwatts.com/api/v1/se3/today.json"
url_tomorrow = "https://spotwatts.com/api/v1/se3/tomorrow.json"


def GetSpot():
    logging.info("electric.GetSpot started")

    # Get database data
    data = check_data()

    if developing:
        print("--------- database response ---------")
        for x in data:
            print(f"{x}: {data[x]}")
        print("....end of data dict print")

    # db structure: data['db_data']
    # value_id:", val[0],
    # "ts_db:", val[1],
    # "start", val[2],
    # "end:", val[3],
    # "value", val[4],
    # "updated", val[5])




    if not data['error']:
        TZ = ZoneInfo("Europe/Stockholm")

        now = datetime.now(TZ)

        today_end = datetime.combine(
            now.date() + timedelta(days=1),
            time.min,
            tzinfo=TZ
        )

        tomorrow_end = today_end + timedelta(days=1)

        publish_time = time(12, 45)

        # Latest interval end timestamp from MariaDB
        latest_db = data['db_data'][3]
        latest_db = latest_db.replace(tzinfo=TZ)

        # 2. Tomorrow's prices
        fetch_tomorrow = (
                now.time() >= publish_time
                and (latest_db is None or latest_db < tomorrow_end)
        )

        # if logic here. Get today? Get tomorrows?
        logging.debug(f"latest in DB: {latest_db} < ts now: {data['timestamp']}")
        if latest_db is None or latest_db < min(now, today_end):
            data['api_period'] = "today"
            logging.info(f"DB has old data ({latest_db}), Call api for {data['api_period']}s data")
            get_data(data, url_today)
            data = check_data()

        # trigger for new data: time now +24 +2 hours, older than last updated record from database
        data['deadline'] = data['db_data'][5] + timedelta(days=1, hours=2)
        latest = data['db_data'][3]

        logging.debug(f"latest in DB: {latest_db} < dl: {tomorrow_end}")

        #if latest < data['deadline']:
        if fetch_tomorrow:

            data['api_period'] = "tomorrow"
            logging.info(f"Call api for {data['api_period']}s data")
            get_data(data, url_tomorrow)

        else:
            pass
    else:
        pass


def check_data() -> dict:
    data = dict()
    data['error'] = True
    data['timestamp'] = datetime.now()
    try:
        h, u, p, d = s.sql()
        db = pymysql.connect(host=h, user=u, passwd=p, db=d)
        cursor = db.cursor()

        sql = "SELECT * FROM NordPool_test ORDER BY value_id DESC"
        #sql = "SELECT * FROM NordPool_test ORDER BY value_id DESC"

        cursor.execute(sql)
        data['db_data'] = cursor.fetchone()
        cursor.close()
        logging.debug("Made a database query")

        if data['db_data'] is None:
            # value_id[0], ts_db[1], start[2], end[3], value[4], updated[5]
            old_date = data['timestamp'] - timedelta(days=2, hours=2)
            data['db_data'] = (0, data['timestamp'], old_date, old_date, 69, old_date)
            logging.debug("Database has an empty set, create arbitrary data to trigger api")
            print("Database had an empty set, create arbitrary data to trigger api")

        data['db_lastrowid'] = data['db_data'][0]
        logging.debug("Has database values")
        data['error'] = False
    except Exception as f:
        msg = f"could not get data from database. Error:\n{f}"
        logging.exception(msg)
        data['error'] = True
    return data


def get_data(data, url):
    path = f"{data['api_period']}.pkl"
    data['api_call'] = None

    if os.path.exists(path):
        logging.debug("SAFE using pickle data")
        with open(path, "rb") as file:
            raw_data = pickle.load(file)
        data['api_call'] = raw_data

    else:
        try:
            response = requests.get(url, timeout=15)

            if response.status_code == 404:
                logging.debug("Tomorrow's electricity prices are not published yet.")
                data['api_call'] = False

            else:
                response.raise_for_status()
                raw_data = response.json()
                data['api_call'] = raw_data
                if developing:
                    pickle.dump(raw_data, open(path, 'wb'))
                    logging.debug(f"Pickle dump @ {path}")
                else:
                    pass

        except requests.RequestException as e:
            logging.exception("Could not retrieve electricity prices")
            data['api_call'] = False

    if data['api_call']:
        verify(raw_data, data)
    else:
        pass


def verify(raw_data, data):
    try:
        # Verify the response
        if raw_data.get('zone') != 'SE3':
            raise ValueError("Unexpected electricity price area")

        if raw_data.get('currency') != 'SEK':
            raise ValueError("Unexpected electricity price currency")

        #hourly_data = raw_data.get('hours')
        interval_data = raw_data.get('intervals')

        if not interval_data:
            raise ValueError("No 15-minute prices returned by API")

    except Exception as e:
        msg = f"Could not retrieve electricity prices. Error:\n{e}"
        logging.exception(msg)
        print(msg)
        data['api_call'] = False

    values = []

    for interval in interval_data:
        values.append({
            'start': datetime.fromisoformat(
                interval['start']
            ).astimezone(timezone.utc),

            'end': datetime.fromisoformat(
                interval['end']
            ).astimezone(timezone.utc),

            'value': float(interval['price']) * 1000
        })

    data['api_first_time'] = values[:1]
    data['api_last_time'] = values[:(len(values) -1)]

    # Preserve the structure expected by the rest of the application
    data['api_call'] = {
        'updated': datetime.now(timezone.utc),
        'currency': 'SEK',
        'areas': {
            'SE3': {
                'values': values
            }
        }
    }

    hrs = (len(values) /4)
    logging.info(
        f"Got {hrs} hours of prices from Spotwatts"
    )

    if developing:
        print("--------- Spotwatts response ---------")
        print("Area: SE3")
        print("Date:", raw_data['date'])
        print("Currency:", raw_data['currency'])
        print("Unit: SEK/MWh (converted)")
        print("hours of 15th minutes:", hrs)
        print(data['api_call'])
        print("--------- End response ---------")

    if data['api_call']:

        updated = data['api_call']['updated']

        try:
            h, u, p, d = s.sql()
            db = pymysql.connect(host=h, user=u, passwd=p, db=d)
            cursor = db.cursor()

            v = data['api_call']['areas']['SE3']['values']

            for x in v:
                columns = []
                values = []

                for y in x:
                    columns.append(y)
                    values.append(x[y])

                columns.append('updated')
                values.append(updated)

                sql = (
                        'INSERT INTO NordPool_test (' +
                        ', '.join(columns) +
                        ') VALUES (' +
                        ('%s, ' * (len(columns) - 1)) + '%s)'
                )

                cursor.execute(str(sql), tuple(values))

            db.commit()

            data['lastrowid'] = cursor.lastrowid

            cursor.close()
            db.close()

            # Verify that all hourly prices were inserted
            expected_rows = len(v)

            logging.debug(f"End. Last row id same? data['lastrowid']: {data['lastrowid']} == "
                          f"data['db_lastrowid']: {data['db_lastrowid']} + expected: "
                          f"{expected_rows} sum: {data['db_lastrowid'] + expected_rows}")

            if data['lastrowid'] == (
                    data['db_lastrowid'] + expected_rows
            ):
                logging.info(
                    f"Successfully added {expected_rows} hourly prices"
                )
            else:
                logging.exception(
                    "Added values do not match expected row count"
                )
                raise ValueError(
                    f"Did not add {expected_rows} rows"
                )

        except ValueError as e:
            logging.exception(f"ValueError:\n{e}")

        except pymysql.Error as e:
            logging.exception(f"Error storing data to database:\n{e}")

        return

    else:
        logging.warning("Has no data to save. Exit")

    return


if __name__ == "__main__":
    log_path = os.path.join(BASE_DIR, "electric.log")
    if developing:
        logging.basicConfig(level=logging.DEBUG, filename=log_path, filemode="w",
                            format="%(asctime)s - %(levelname)s - %(message)s")
    else:
        logging.basicConfig(level=logging.WARNING, filename=log_path, filemode="w",
                            format="%(asctime)s - %(levelname)s - %(message)s")
    logging.info("electric.py stared standalone")

    GetSpot()
