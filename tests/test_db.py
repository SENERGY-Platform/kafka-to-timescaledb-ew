"""
   Copyright 2026 InfAI (CC SES)

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
"""

import datetime
import os
import socket
import unittest
import ew
import psycopg2

# A PostgreSQL to test against, for example postgresql://postgres:test@localhost:5432/test.
DSN = os.getenv("EW_TEST_DSN")


@unittest.skipUnless(DSN, "EW_TEST_DSN names no PostgreSQL")
class TestConnectDB(unittest.TestCase):
    def test_keepalives(self):
        conn = ew.connect_db(dsn=DSN)
        try:
            sock = socket.socket(fileno=os.dup(conn.fileno()))
            try:
                self.assertEqual(sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE), 1)
                self.assertEqual(sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE), 60)
                self.assertEqual(sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL), 10)
                self.assertEqual(sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT), 6)
            finally:
                sock.close()
        finally:
            conn.close()


@unittest.skipUnless(DSN, "EW_TEST_DSN names no PostgreSQL")
class TestWriteRows(unittest.TestCase):
    def setUp(self):
        self.conn = psycopg2.connect(DSN)
        with self.conn.cursor() as cursor:
            cursor.execute('DROP TABLE IF EXISTS "present"')
            cursor.execute('DROP TABLE IF EXISTS "missing"')
            cursor.execute('CREATE TABLE "present" ("time" TIMESTAMPTZ, "value" DOUBLE PRECISION)')
        self.conn.commit()

    def tearDown(self):
        with self.conn.cursor() as cursor:
            cursor.execute('DROP TABLE IF EXISTS "present"')
        self.conn.commit()
        self.conn.close()

    def _count(self):
        with self.conn.cursor() as cursor:
            cursor.execute('SELECT count(*) FROM "present"')
            return cursor.fetchone()[0]

    def test_missing_table_keeps_other_rows(self):
        row = (("time", "value"), [(datetime.datetime.now(datetime.timezone.utc), 1.0)])
        present = ("export-present", None, [row])
        missing = ("export-missing", None, [row])
        for order in (("present", "missing"), ("missing", "present")):
            with self.subTest(order=order):
                worker_conn = psycopg2.connect(DSN)
                try:
                    worker = ew.ExportWorker(db_conn=worker_conn, data_client=None, filter_client=None)
                    before = self._count()
                    worker._write_rows(rows_batch={name: present if name == "present" else missing for name in order})
                    self.assertEqual(self._count(), before + 1)
                finally:
                    worker_conn.close()


if __name__ == "__main__":
    unittest.main()
