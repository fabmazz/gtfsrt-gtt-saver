# GTFS Realtime positions saver for GTT

This repository contains an executable python script for polling the GTT GTFS Realtime API for vehicle positions and save them incrementally. How to run:
```
python saveupdates.py
```
Additional arguments:
- `-lf`, `--logfile` + file name saves the log to the specified file, with rotation
- `-j`, `--journal` saves the log in the linux systemd journal (needs the `systemd` library to be installed)
- `--no-data` will skip the download of trips and patterns from MaTO

Also, include a `monitoring.json` file in this folder to report the data collection status using [healthchecks.io](https://healthchecks.io)-like ping URLs:
```json
{
	"url_ping": "https://hc-ping.com/id1",
	"url_gtt_gtfs_ping": "https://hc-ping.com/id2"
}
```
The `url_ping` is the one to ping to report that the script is running correctly; the `url_gtt_gtfs_ping` is the one for reporting that  GTFS Realtime service is actually sending data.

## License

This project is licensed under the **LGPL-3.0**.

However, certain files in the project are covered by the **Mozilla Public License 2.0 (MPL-2.0)**. Specifically:
- `convert_upds.py`
- `install_systemd.py`
- `merge_updates.py`
- `parse_updates.py`
- `parse_updates_new_folder.py`
- `updatesaver/protowriter.py`
- `updatesaver/matolib.py`
- `updatesaver/libdates.py`

Any modifications made to these specific files remain subject to the MPL-2.0. The final executable (e.g., `saveupdates.py` and related scripts) is distributed as a larger work under the LGPL-3.0, while preserving the rights provided by the MPL for the individual files mentioned above.