import os.path
import requests
from datetime import datetime, timedelta, timezone
import pymysql
import logging

import secret as s


# in case of stand-alone run
developing = s.settings()
# path for local database
BASE_DIR = os.path.dirname(os.path.abspath(__file__))


class GetSpot:
    """Determine if new electric prices should be appended to database"""
    def __init__(self) -> None:
        logging.info("electric.GetSpot started")
        self.data = {'ts_code': datetime.now()}
        self.msg = str

        # main loop
        self.handle_data = True
        while self.handle_data:
            # got relevant data?
            self.data['fresh'] = False
            self.check_data()

            # Need to get tomorrow's data?
            if self.data['fresh']:
                self.handle_data = False

            else:
                self.get_data()
                print("Refill remote db (NordPol)")

        if developing:
            print("Developing mode - Print data:")
            for x in self.data:
                print(x, ":", self.data[x])
        else:
            pass

        logging.info("End of electric stats")

    def check_data(self):
        self.data['db_data'] = None

        try:
            h, u, p, d = s.sql()
            db = pymysql.connect(host=h, user=u, passwd=p, db=d)
            cursor = db.cursor()

            sql = "SELECT * FROM NordPool ORDER BY value_id DESC LIMIT 24"

            cursor.execute(sql)
            self.data['db_data'] = cursor.fetchall()
            cursor.close()
            logging.debug("Fetched the most recent data from database")
        except Exception as f:
            msg = f"could not get data from database. Error:\n{f}"
            logging.exception(msg)
            self.handle_data = False

        if self.data['db_data']:

            self.data['db_updated'] = self.data['db_data'][0][5]
            self.data['db_lastrowid'] = self.data['db_data'][0][0]
            # trigger for new data: time now +24 +2 hours, older than last updated record from database
            self.data['deadline'] = self.data['db_updated'] + timedelta(days=1, hours=2)

            # need to get new data?
            if self.data['ts_code'] > self.data['deadline']:
                logging.info("Data is old. Time to get new data")
                self.data['fresh'] = False
            else:
                logging.debug("Data still fresh in database")
                self.data['fresh'] = True

        else:
            logging.warning("has no data from database")
            self.handle_data = False

        return


    def get_data(self):
        self.data['api_call'] = None

        try:
            url = "https://spotwatts.com/api/v1/se3/tomorrow.json"

            try:
                response = requests.get(url, timeout=15)

                if response.status_code == 404:
                    logging.info("Tomorrow's electricity prices are not published yet.")
                    print("Tomorrow's prices are not available yet. Try again after 13:00.")
                    self.data['api_call'] = False

                else:
                    response.raise_for_status()
                    raw_data = response.json()
                    self.data['api_call'] = raw_data

            except requests.RequestException as e:
                logging.exception("Could not retrieve electricity prices")
                print(f"Could not retrieve electricity prices. Error:\n{e}")
                self.data['api_call'] = False

            # Verify the response
            if raw_data.get('zone') != 'SE3':
                raise ValueError("Unexpected electricity price area")

            if raw_data.get('currency') != 'SEK':
                raise ValueError("Unexpected electricity price currency")

            #hourly_data = raw_data.get('hours')
            interval_data = raw_data.get('intervals')

            if not interval_data:
                raise ValueError("No 15-minute prices returned by API")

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

            # Preserve the structure expected by the rest of the application
            self.data['api_call'] = {
                'updated': datetime.now(timezone.utc),
                'currency': 'SEK',
                'areas': {
                    'SE3': {
                        'values': values
                    }
                }
            }

            logging.info(
                f"Got {len(values)} hourly prices from Spotwatts"
            )

            print("--------- Spotwatts response ---------")
            print("Area: SE3")
            print("Date:", raw_data['date'])
            print("Currency:", raw_data['currency'])
            print("Unit: SEK/MWh (converted)")
            print("Number of hours:", len(values))
            print(self.data['api_call'])
            print("--------- End response ---------")

        except Exception as e:
            msg = f"Could not retrieve electricity prices. Error:\n{e}"
            logging.exception(msg)
            print(msg)
            self.data['api_call'] = False

        if self.data['api_call']:

            updated = self.data['api_call']['updated']

            try:
                h, u, p, d = s.sql()
                db = pymysql.connect(host=h, user=u, passwd=p, db=d)
                cursor = db.cursor()

                v = self.data['api_call']['areas']['SE3']['values']

                for x in v:
                    columns = []
                    values = []

                    for y in x:
                        columns.append(y)
                        values.append(x[y])

                    columns.append('updated')
                    values.append(updated)

                    sql = (
                            'INSERT INTO NordPool (' +
                            ', '.join(columns) +
                            ') VALUES (' +
                            ('%s, ' * (len(columns) - 1)) + '%s)'
                    )

                    cursor.execute(str(sql), tuple(values))

                db.commit()

                self.data['lastrowid'] = cursor.lastrowid

                cursor.close()
                db.close()

                print("End. Last row id:", self.data['lastrowid'])

                # Verify that all hourly prices were inserted
                expected_rows = len(v)

                if self.data['lastrowid'] == (
                        self.data['db_lastrowid'] + expected_rows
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
                self.handle_data = False

            except pymysql.Error as e:
                logging.exception(f"Error storing data to database:\n{e}")
                self.handle_data = False

            return

        else:
            logging.warning("Has no data to save. Exit")
            self.handle_data = False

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
