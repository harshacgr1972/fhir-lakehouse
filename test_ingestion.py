import unittest
import tempfile
from ingestion import capture, days, records
import json


class TestIngest(unittest.TestCase):
    def test_dates(self):
        self.assertEqual(days("2024-03-02"), ["2024-02-28","2024-02-29","2024-03-01"])

    def test_pages(self):
        a = b'{"resourceType":"Bundle","type":"searchset","link":[{"relation":"next","url":"?page=2"}]}'
        b = b'{"resourceType":"Bundle","type":"searchset","total":0}'
        pages = iter([a,b])
        with tempfile.TemporaryDirectory() as root:
            folder = capture(root,"Patient","2024-02-29",lambda url:next(pages))
            log = json.loads((folder/"manifest.json").read_text())
            self.assertEqual(len(log),2)
            self.assertIn("lt2024-03-01",log[0][-1])
            self.assertTrue(log[1][-1].endswith("?page=2"))
            self.assertEqual((folder/log[0][0]).read_bytes(),a)

    def test_hash(self):
        def digest(version, active):
            obj = dict(resourceType="Patient",id="abc",active=active,
                       meta=dict(versionId=version,lastUpdated="2025-01-01T00:00:00Z"))
            return next(records(json.dumps(dict(entry=[dict(resource=obj)])),"Patient"))[3]
        self.assertEqual(digest("1",True),digest("2",True))
        self.assertNotEqual(digest("2",True),digest("3",False))

    def test_loop(self):
        with tempfile.TemporaryDirectory() as root, self.assertRaises(ValueError):
            capture(root,"Condition","2025-01-01",lambda u:json.dumps(dict(
                resourceType="Bundle",type="searchset",link=[dict(relation="next",url=u)])).encode())
