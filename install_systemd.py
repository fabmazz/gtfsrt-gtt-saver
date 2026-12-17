#!/usr/bin/env python3

# Copyright (C) 2026  Fabio Mazza
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.
import argparse
import os
import sys
import subprocess
import pwd
import grp
from pathlib import Path

UNIT_TITLE = "GTFS RT Updates Downloader service (Torino)"

def run(cmd):
    subprocess.run(cmd, check=True)

def main(
    script_with_args:str="main.py",
    action:str="install",
    unit_name:str="gtfs_updatesaver",
    system:bool=False
    ):
    # Path to the folder that contains your venv and your script
    project_dir = Path.cwd()#Path.home() / "path/to/your/project"

    sc_args = script_with_args.split(" ")
    script_name= sc_args.pop(0)

    unit_file = unit_name+".service"
    
    venv_python = Path(sys.executable) #project_dir / "venv" / "bin" / "python"
    script_path = project_dir / script_name

    # Optional: how systemd will launch it
    working_directory = project_dir

    uid = os.getuid()
    gid = os.getgid()
    user = pwd.getpwuid(uid).pw_name
    group = grp.getgrgid(gid).gr_name

    extra_sys = f"\nUser={user}\nGroup={group}" if system else ""

    # ---- Build the unit content ----
    unit_text = f"""\
[Unit]
Description="{UNIT_TITLE}"
After=network-online.target
Wants=network-online.target

[Service]
Type=simple{extra_sys}
WorkingDirectory={working_directory}
ExecStart={venv_python} {script_path} {" ".join(sc_args)}
Environment="PYTHONUNBUFFERED=1"
Restart=on-failure
RestartSec=5
StandardOutput=journal
StandardError=journal

[Install]
WantedBy={'multi-user.target' if system else 'default.target'}
"""

    # ---- Validate paths ----
    if not venv_python.exists():
        raise FileNotFoundError(f"venv python not found: {venv_python}")
    if not script_path.exists():
        raise FileNotFoundError(f"python script not found: {script_path}")

    if action == "print":
        ### do not really install, just print the content
        print("====== Content of the systemd unit =======")
        print(unit_text)
        # don't do anything else
    elif action == "save":
        fsave = project_dir / unit_file
        fsave.write_text(unit_text, encoding="utf-8")
        print(f"Wrote unit file: {fsave} ")
    elif action == "install":
        if not system:
            # Where to write the unit file for your user
            unit_dir = Path.home() / ".config" / "systemd" / "user"
            unit_path = unit_dir / unit_file
            # ---- Write the unit file ----
            unit_dir.mkdir(parents=True, exist_ok=True)
            unit_path.write_text(unit_text, encoding="utf-8")
            print(f"Wrote unit file: {unit_path}")

            # ---- Reload + enable ----
            # Note: systemctl --user affects your current user instance
            run(["systemctl", "--user", "daemon-reload"])
            run(["systemctl", "--user", "enable", "--now", unit_file])

            print(f"Enabled and started: {unit_file}")
            print("Check logs with:")
            print(f"  journalctl --user -u {unit_file} -f")
        else:
            unit_path = Path("/etc/systemd/system") / unit_file

            # Write unit file (requires root). We'll use sudo to do the write robustly.
            # This avoids relying on shell redirection with subprocess.
            unit_dir = unit_path.parent
            tmp_path = Path("/tmp") / f"{unit_file}.unit"
            tmp_path.write_text(unit_text, encoding="utf-8")

            run(["sudo", "mkdir", "-p", str(unit_dir)])
            run(["sudo", "install", "-m", "0644", str(tmp_path), str(unit_path)])
            try:
                tmp_path.unlink(missing_ok=True)
            except Exception:
                pass

            print(f"Wrote unit file: {unit_path}")
            print(f"Service will run as: {user}:{group}")

            # Reload + enable/start (requires root)
            run(["sudo", "systemctl", "daemon-reload"])
            run(["sudo", "systemctl", "enable", "--now", unit_name])

            print(f"Enabled and started: {unit_name}")
            print(f"Logs: journalctl -u {unit_name} -f")

    else:
        raise ValueError("action not recognised")

if __name__ == "__main__":
    argp = argparse.ArgumentParser("Systemd unit installer")
    argp.add_argument("action", choices=["install", "print", "save"])
    argp.add_argument("script_name", help="name of the script file to run")
    argp.add_argument("--unit_name", default="gtfs_updatesaver")
    argp.add_argument("--system", action="store_true", help="Write the unit as system one")

    args = argp.parse_args()

    main(args.script_name,args.action, unit_name=args.unit_name, system=args.system)