#!/usr/bin/env python3
import argparse
import os
import sys
import subprocess
from pathlib import Path

UNIT_TITLE = "GTFS RT Updates Downloader service (Torino)"

def run(cmd):
    subprocess.run(cmd, check=True)

def main(
    script_with_args:str="main.py",
    action:str="install",
    unit_name:str="gtfs_updatesaver",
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

    # ---- Build the unit content ----
    unit_text = f"""\
[Unit]
Description="{UNIT_TITLE}"
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory={working_directory}
ExecStart={venv_python} {script_path} {" ".join(sc_args)}
Environment="PYTHONUNBUFFERED=1"
Restart=on-failure
RestartSec=5
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=default.target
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
        raise ValueError("action not recognised")

if __name__ == "__main__":
    argp = argparse.ArgumentParser("Systemd unit installer")
    argp.add_argument("action", choices=["install", "print", "save"])
    argp.add_argument("script_name", help="name of the script file to run")
    argp.add_argument("--unit_name", default="gtfs_updatesaver.service")

    args = argp.parse_args()

    main(args.script_name,args.action, unit_file=args.unit_name)