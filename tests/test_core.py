import os, sys, json, time, tempfile, threading, unittest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from ringlog import Level, Record, RingBuffer, Logger, JsonFormatter, TextFormatter


class LevelTests(unittest.TestCase):
    def test_ordering(self):
        self.assertLess(Level.DEBUG, Level.INFO)
        self.assertLess(Level.ERROR, Level.CRITICAL)

    def test_parse(self):
        self.assertEqual(Level.parse("info"), Level.INFO)
        self.assertEqual(Level.parse("WARNING"), Level.WARNING)
        with self.assertRaises(ValueError):
            Level.parse("verbose")


class RecordTests(unittest.TestCase):
    def test_to_dict(self):
        r = Record(ts=0, level=Level.INFO, logger="t", message="hi", fields={"a": 1})
        d = r.to_dict()
        self.assertEqual(d["level"], "INFO")
        self.assertEqual(d["fields"], {"a": 1})
        self.assertIn("T", d["ts"])

    def test_formatters(self):
        r = Record(ts=0, level=Level.INFO, logger="t", message="hi", fields={"a": 1})
        js = JsonFormatter().format(r)
        self.assertEqual(json.loads(js)["message"], "hi")
        txt = TextFormatter().format(r)
        self.assertIn("[INFO]", txt)
        self.assertIn("a=1", txt)


class RingBufferTests(unittest.TestCase):
    def test_eviction(self):
        b = RingBuffer(3)
        for i in range(5):
            b.append(Record(ts=i, level=Level.INFO, logger="t", message=str(i)))
        self.assertEqual(len(b), 3)
        self.assertEqual([r.message for r in b.snapshot()], ["2", "3", "4"])

    def test_tail(self):
        b = RingBuffer(10)
        for i in range(5):
            b.append(Record(ts=i, level=Level.INFO, logger="t", message=str(i)))
        self.assertEqual([r.message for r in b.tail(2)], ["3", "4"])

    def test_clear(self):
        b = RingBuffer(5)
        b.append(Record(ts=0, level=Level.INFO, logger="t", message="x"))
        b.clear()
        self.assertEqual(len(b), 0)

    def test_reject_zero(self):
        with self.assertRaises(ValueError):
            RingBuffer(0)

    def test_thread_safety(self):
        b = RingBuffer(10000)
        def worker(n):
            for i in range(500):
                b.append(Record(ts=i, level=Level.INFO, logger="t", message=f"{n}-{i}"))
        ts = [threading.Thread(target=worker, args=(n,)) for n in range(4)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        self.assertEqual(len(b), 2000)


class LoggerTests(unittest.TestCase):
    def test_level_filtering(self):
        log = Logger("t", level=Level.WARNING)
        log.debug("d")
        log.info("i")
        log.warning("w")
        log.error("e")
        self.assertEqual(len(log.buffer), 2)

    def test_structured_fields(self):
        log = Logger("t")
        rec = log.info("served", status=200, path="/")
        self.assertEqual(rec.fields, {"status": 200, "path": "/"})

    def test_query(self):
        log = Logger("t")
        log.info("alpha")
        log.error("beta")
        log.warning("gamma")
        self.assertEqual(len(log.query(level=Level.ERROR)), 1)
        self.assertEqual(len(log.query(contains="a")), 3)  # alpha, beta, gamma all contain 'a'
        self.assertEqual(len(log.query(level=Level.WARNING, contains="g")), 1)
        self.assertEqual(len(log.query(limit=1)), 1)

    def test_query_time_range(self):
        log = Logger("t")
        now = time.time()
        log.log(Level.INFO, "a")
        log.log(Level.INFO, "b")
        self.assertEqual(len(log.query(since=now)), 2)
        self.assertEqual(len(log.query(until=now)), 0)

    def test_count_and_stats(self):
        log = Logger("t", capacity=10)
        log.info("x")
        log.error("y")
        self.assertEqual(log.count_by_level(), {"INFO": 1, "ERROR": 1})
        s = log.stats()
        self.assertEqual(s["buffered"], 2)
        self.assertEqual(s["capacity"], 10)

    def test_exception_helper(self):
        log = Logger("t")
        try:
            1 / 0
        except ZeroDivisionError as e:
            rec = log.exception("failed", e)
        self.assertEqual(rec.fields["exc_type"], "ZeroDivisionError")

    def test_callable_sink(self):
        lines = []
        log = Logger("t", sink=lines.append)
        log.info("hello")
        self.assertEqual(len(lines), 1)
        self.assertIn("hello", lines[0])

    def test_file_sink_and_rotation(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "app.log")
            log = Logger("t", sink=path, rotate_bytes=120, max_backups=2)
            for i in range(50):
                log.info(f"message number {i} with some padding text")
            log.flush()
            self.assertTrue(os.path.exists(path))
            self.assertTrue(os.path.exists(path + ".1"))
            with open(path, encoding="utf-8") as f:
                last = f.readline()
            self.assertIn("message", last)

    def test_flush_returns_pending(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "app.log")
            log = Logger("t", sink=path)
            log.info("one")
            n = log.flush()
            self.assertGreaterEqual(n, 0)
            with open(path, encoding="utf-8") as f:
                self.assertIn("one", f.read())


if __name__ == "__main__":
    unittest.main(verbosity=2)
