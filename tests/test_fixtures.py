import csv,json,pathlib,tempfile,unittest
from lakehouse.fixtures import fixtures,write_fixtures,ORDER_COLUMNS

ROOT=pathlib.Path(__file__).resolve().parents[1]
class FixtureTests(unittest.TestCase):
    def test_batches(self):
        data=fixtures()
        self.assertEqual(len(data["batch_001"]["orders"]),4)
        events=data["batch_002"]["orders"]
        self.assertEqual(len(events),10)
        self.assertEqual(len({r[0] for r in events}),9)
        self.assertEqual(len(fixtures(100)["batch_001"]["orders"]),54)
    def test_input_is_immutable(self):
        with tempfile.TemporaryDirectory() as temp:
            write_fixtures(temp)
            p=pathlib.Path(temp)
            with (p/"batch_001"/"purchase_orders.csv").open() as f:
                self.assertEqual(next(csv.reader(f)),ORDER_COLUMNS)
            with (p/"batch_001"/"inventory.jsonl").open() as f:
                self.assertEqual(len([json.loads(line) for line in f]),6)
            with self.assertRaises(FileExistsError):write_fixtures(temp)
    def test_code_syntax(self):
        for path in list((ROOT/"lakehouse").glob("*.py"))+list((ROOT/"airflow"/"dags").glob("*.py"))+[ROOT/"main.py"]:
            compile(path.read_text(),str(path),"exec")
        for path in (ROOT/"databricks").glob("*.ipynb"):
            for c in json.loads(path.read_text())["cells"]:
                if c["cell_type"]=="code": compile("".join(c["source"]),str(path),"exec")
if __name__=="__main__":unittest.main()
