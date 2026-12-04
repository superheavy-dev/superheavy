import importlib.util
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location("wheel", Path(__file__).with_name("wheel.py"))
wheel = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wheel)


class PypiVersion(unittest.TestCase):
    def test_maps_releases_and_prereleases(self):
        for cargo, pypi in [
            ("0.0.0", "0.0.0"),
            ("1.20.3", "1.20.3"),
            ("0.1.0-alpha.0", "0.1.0a0"),
            ("0.1.0-beta.2", "0.1.0b2"),
            ("0.1.0-rc.1", "0.1.0rc1"),
            ("2.0.0-rc.10", "2.0.0rc10"),
        ]:
            self.assertEqual(wheel.pypi_version(cargo), pypi)

    def test_refuses_what_pypi_cannot_express(self):
        for cargo in [
            "0.1.0-rc1",
            "0.1.0-rc.1.2",
            "0.1.0-dev.1",
            "0.1.0-pre",
            "0.1.0+build.5",
            "0.1.0-rc.01",
            "01.0.0",
            "0.1",
            "v0.1.0",
        ]:
            with self.assertRaises(SystemExit, msg=cargo):
                wheel.pypi_version(cargo)


if __name__ == "__main__":
    unittest.main()
