"""Offline tests: no AP access, routes, radio or NMS services changed."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("ap_txpower", ROOT / "tools/ap_txpower.py")
power = importlib.util.module_from_spec(spec)
spec.loader.exec_module(power)


def table(freq):
    # Legacy entries from previously collected AP tables. Extra HE row tests NA.
    values = {2412: "92 92 92 92", 5180: "80 80 80 73", 6115: "58 37 24 15"}[freq]
    rows = [f"{i + 4} OFDM 0x{i:03x} {values}" for i in range(8)]
    if freq == 2412:
        rows = [f"{i} CCK 0x{256+i:x} 96 96 96 94" for i in range(4)] + rows
    # Sparse/high index is intentional: observed header says 1164, max index 1451.
    rows += ["1451 EHT320 0x56d NA NA NA 60"]
    return (f"* powers are in 0.25 dBm steps\nreg domain-22 chan freq-{freq}\n"
            "power limit-60 max reg-domain Power-120\nNo.of tx chain-4 No.of rates-1164\n"
            "**************** SU ****************\n"
            "Rate idx Preamble Rate code 1-Chain 2-Chain 3-Chain 4-Chain\n" + "\n".join(rows) + "\n")


def document():
    iw = "phy#0\n"
    for n, (freq, width, center, ch) in enumerate([(2412, 20, 2412, 1), (5180, 80, 5210, 36), (6115, 320, 6265, 33)]):
        iw += (f" Interface wlan{n}.2\n  addr 02:00:00:00:00:0{n}\n  ssid Lab \\\"test\\\"\n  type AP\n  Power mode: 0\n"
               f"  channel {ch} ({freq} MHz), width: {width} MHz, center1: {center} MHz\n  txpower 27.00 dBm\n")
    return {"schema_version": 1, "ap_id": "AP3", "role": "controller",
            "captured_at_utc": "2026-12-01T00:00:00Z", "table_type": "SU", "unit_dbm": .25,
            "assumed_beacon_tx_chains": 4, "power_semantics": "firmware_target_per_chain_inferred",
            "user_limit_in_table": False,
            "metadata": {"hostname": "prplOS-fff958\n", "iw_dev": iw,
                         "system_board": json.dumps({"model": "WNC LRG1", "release": {"revision": "test"}}),
                         "firmware": "[ 19.3] ath12k_pci fw_version 0x141e7fff\n",
                         "iw_reg": "country US: DFS-FCC\n",
                         "antenna_config": "Configured Antennas: TX 0xf RX 0xf\n",
                         "configured_uci_txpower": ""},
            "radios": [{"debugfs_path": f"/sys/kernel/debug/ieee80211/phy00/ath12k_hw{i}/tpc_stats\n",
                        "raw_tpc": table(f)} for i, f in enumerate([2412, 5180, 6115])]}


class SnapshotTests(unittest.TestCase):
    def test_shell_watchdog_success_failure_and_timeout(self):
        source = (ROOT / 'tools/export_ap_txpower.sh').read_text()
        function = source.split('run_bounded() (', 1)[1].split('\ntopology()', 1)[0]
        function = 'run_bounded() (' + function
        for command, expected in [('run_bounded 5 printf ready', 0),
                                  ('run_bounded 5 sh -c "exit 7"', 7),
                                  ('run_bounded 1 sleep 10', None)]:
            result = subprocess.run(['sh', '-c', 'set -eu\n' + function + '\n' + command],
                                    capture_output=True, text=True, timeout=4)
            if expected is None:
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('Timed out', result.stderr)
            else:
                self.assertEqual(result.returncode, expected, result.stderr)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.src = self.root / "export.json"
        self.doc = document()

    def save(self):
        self.src.write_text(json.dumps(self.doc))
        return power.load_snapshot(self.src)

    def test_units_and_missing_values(self):
        snapshot = self.save()
        self.assertEqual(snapshot['radios'][2]['rows'][0]['target_dbm_by_chain_count'][3], 3.75)
        self.assertIsNone(snapshot['radios'][2]['rows'][-1]['target_dbm_by_chain_count'][0])

    def test_stable_profile_and_changed_configuration(self):
        first = self.save()
        self.doc['captured_at_utc'] = '2026-12-02T00:00:00Z'
        self.doc['metadata']['iw_dev'] = self.doc['metadata']['iw_dev'].replace('27.00', '29.00')
        second = self.save()
        self.assertEqual(first['profile_id'], second['profile_id'])
        self.assertNotEqual(first['snapshot_id'], second['snapshot_id'])
        self.doc['metadata']['iw_reg'] = 'country TW: DFS-FCC\n'
        self.assertNotEqual(first['profile_id'], self.save()['profile_id'])

    def test_invalid_does_not_replace_current(self):
        self.save()
        _, target = power.install_snapshot(self.src, self.root / 'data')
        previous = target.read_bytes()
        self.doc['radios'][0]['raw_tpc'] = 'truncated'
        self.src.write_text(json.dumps(self.doc))
        with self.assertRaises(ValueError):
            power.install_snapshot(self.src, self.root / 'data')
        self.assertEqual(previous, target.read_bytes())

    def test_install_consumes_only_valid_named_staging_file(self):
        directory = self.root / 'data/ap_txpower'
        incoming = directory / 'incoming/AP3_txpower.json'
        incoming.parent.mkdir(parents=True)
        incoming.write_text(json.dumps(self.doc))
        snapshot, target = power.install_snapshot(incoming, directory)
        self.assertFalse(incoming.exists())
        self.assertTrue(target.exists())
        self.assertTrue((directory / 'history' / f"AP3_{snapshot['snapshot_id']}.json").exists())
        previous = target.read_bytes()
        incoming.write_text('{}')
        with self.assertRaises(ValueError):
            power.install_snapshot(incoming, directory)
        self.assertTrue(incoming.exists())
        self.assertEqual(target.read_bytes(), previous)
        self.save()
        power.install_snapshot(self.src, directory)
        self.assertTrue(self.src.exists())

    def test_history_and_identity_guard(self):
        self.save()
        power.install_snapshot(self.src, self.root / 'data')
        self.doc['captured_at_utc'] = '2026-12-02T00:00:00Z'
        self.save()
        power.install_snapshot(self.src, self.root / 'data')
        self.assertEqual(len(list((self.root / 'data/history').glob('*.json'))), 2)
        self.doc['metadata']['hostname'] = 'another-ap'
        self.save()
        with self.assertRaisesRegex(ValueError, 'different hostname'):
            power.install_snapshot(self.src, self.root / 'data')

    def test_mismatched_channel_and_missing_radio(self):
        self.doc['metadata']['iw_dev'] = self.doc['metadata']['iw_dev'].replace('5180 MHz', '5200 MHz')
        with self.assertRaisesRegex(ValueError, 'No active AP'):
            self.save()
        self.doc = document()
        self.doc['radios'].pop()
        with self.assertRaisesRegex(ValueError, 'three radio'):
            self.save()

    def test_missing_legacy_or_duplicate_rows_rejected(self):
        raw = table(6115)
        with self.assertRaisesRegex(ValueError, 'Missing legacy'):
            power.parse_table(raw.replace('4 OFDM 0x000 58 37 24 15\n', ''))
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            power.parse_table(raw + '4 OFDM 0x000 58 37 24 15\n')

    def test_shell_export_and_failure_atomicity(self):
        # Redirect only the test COPY of the script to a fake AP filesystem.
        script = (ROOT / 'tools/export_ap_txpower.sh').read_text()
        fake = self.root / 'fake'
        fake.mkdir()
        bins = self.root / 'bin'
        bins.mkdir()
        for i, item in enumerate(self.doc['radios']):
            d = fake / f'phy00/ath12k_hw{i}'
            d.mkdir(parents=True)
            (d / 'tpc_stats').write_text(item['raw_tpc'])
            (d / 'tpc_stats_type').write_text('1\n')
        (self.root / 'hostname').write_text('prplOS-fff958\n')
        script = script.replace('/tmp/', str(self.root) + '/')
        script = script.replace('/sys/kernel/debug/ieee80211', str(fake))
        script = script.replace('/proc/sys/kernel/hostname', str(self.root / 'hostname'))
        test_script = self.root / 'export.sh'
        test_script.write_text(script)
        # Command shims output only supplied fixture data.
        for cmd in ['iw', 'ubus', 'uci', 'dmesg']:
            p = bins / cmd
            program = ('#!/usr/bin/env python3\nimport sys\na=sys.argv[1:]\n' +
                       'doc=' + repr(self.doc) + '\n' +
                       'cmd=' + repr(cmd) + '\n' +
                       "if cmd=='iw': print(doc['metadata']['iw_dev'] if a==['dev'] else doc['metadata']['iw_reg'] if a==['reg','get'] else doc['metadata']['antenna_config'],end='')\n" +
                       "elif cmd=='ubus': print(doc['metadata']['system_board'])\n" +
                       "elif cmd=='dmesg': print(doc['metadata']['firmware'],end='')\n" +
                       "else: print('wireless.radio0.key=SECRET_MUST_NOT_EXPORT')\n")
            p.write_text(program)
            p.chmod(0o755)
        env = dict(os.environ, PATH=str(bins) + os.pathsep + os.environ['PATH'])
        output = self.root / 'result.json'
        run = lambda: subprocess.run(['sh', str(test_script), 'AP3', 'controller', str(output)],
                                      env=env, capture_output=True, text=True, timeout=30)
        result = run()
        self.assertEqual(result.returncode, 0, result.stderr)
        captured = output.read_text()
        self.assertNotIn('SECRET_MUST_NOT_EXPORT', captured)
        exported = json.loads(captured)
        self.assertEqual(exported['metadata']['iw_dev'], self.doc['metadata']['iw_dev'])
        # Restore production paths solely for loader validation.
        for item in exported['radios']:
            item['debugfs_path'] = item['debugfs_path'].replace(str(fake), '/sys/kernel/debug/ieee80211')
        self.src.write_text(json.dumps(exported))
        power.load_snapshot(self.src)
        (fake / 'phy00/ath12k_hw1/tpc_stats').write_text('broken\n')
        self.assertNotEqual(run().returncode, 0)
        self.assertEqual(output.read_text(), captured)
        self.assertFalse((self.root / 'ap_txpower_export.lock').exists())
        (fake / 'phy00/ath12k_hw1/tpc_stats').write_text(table(5180))
        iw_shim = bins / 'iw'
        original = iw_shim.read_text()
        inject = ('from pathlib import Path\np=Path(' + repr(str(self.root / 'counter')) + ')\n'
                  "if a==['dev']:\n n=int(p.read_text())+1 if p.exists() else 1\n p.write_text(str(n))\n"
                  " if n>1: doc['metadata']['iw_dev']=doc['metadata']['iw_dev'].replace('5180 MHz','5200 MHz')\n")
        iw_shim.write_text(original.replace("if cmd=='iw':", inject + "if cmd=='iw':"))
        result = run()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('topology changed', result.stderr)
        self.assertEqual(output.read_text(), captured)


if __name__ == '__main__':
    unittest.main()
