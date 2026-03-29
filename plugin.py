#!/usr/bin/env python3
# -*- coding: utf-8 -*-
#
# Domoticz Plugin: Zigbee Async Loop Monitor
#
# Monitors the asyncio event loop latency of the Zigbee for Domoticz plugin
# from the outside, without being part of it.
#
# The Zigbee plugin writes latency samples to a shared JSON file.
# This plugin reads that file periodically and exposes:
#   - A "Loop Latency" text/alert device
#   - A "Loop Blocked" counter device (number of threshold breaches)
#   - A "Loop Status" alert device (OK / WARNING / ERROR)
#
# SPDX-License-Identifier: GPL-3.0 license
#
# Place this file in:
#   domoticz/plugins/ZigbeeLoopMonitor/plugin.py
#
"""
<plugin key="ZigbeeLoopMonitor"
        name="Zigbee Async Loop Monitor"
        author="pipiche38"
        version="1.0.0"
        externallink="https://github.com/zigbeefordomoticz/Domoticz-Zigbee"
        wikilink=""
        description="Monitors the asyncio event-loop latency of the Zigbee for Domoticz plugin.">
    <params>
        <param field="Mode1"
               label="Status file path"
               width="400px"
               required="true"
               default="/tmp/zigbee_loop_monitor.json"/>
        <param field="Mode2"
               label="Poll interval (seconds)"
               width="80px"
               required="true"
               default="5"/>
        <param field="Mode3"
               label="Warning threshold (s)"
               width="80px"
               required="true"
               default="3.5"/>
        <param field="Mode4"
               label="Error threshold (s)"
               width="80px"
               required="true"
               default="5.0"/>
        <param field="Mode6"
               label="Debug"
               width="100px">
            <options>
                <option label="True" value="Debug"/>
                <option label="False" value="Normal" default="true"/>
            </options>
        </param>
    </params>
</plugin>
"""

import json
import os
import time
import threading

import Domoticz  # type: ignore  (available only inside Domoticz runtime)


# ---------------------------------------------------------------------------
# Unit numbers for virtual devices created by this plugin
# ---------------------------------------------------------------------------
UNIT_LATENCY   = 1   # Custom sensor – last measured latency in ms
UNIT_BLOCKED   = 2   # Counter – cumulative threshold-breach count
UNIT_STATUS    = 3   # Alert   – OK / WARNING / ERROR


class BasePlugin:
    """
    Domoticz plugin class for monitoring Zigbee async-loop latency.

    Life-cycle
    ----------
    onStart  → create virtual devices, start background reader thread
    onStop   → signal thread to stop, join it
    onHeartbeat → (fallback) read status file if thread is not used
    """

    def __init__(self):
        self._status_file: str = "/tmp/zigbee_loop_monitor.json"
        self._poll_interval: float = 5.0
        self._warn_threshold: float = 3.5
        self._err_threshold: float  = 5.0
        self._debug: bool = False

        self._stop_event = threading.Event()
        self._reader_thread: threading.Thread | None = None

        # State kept between polls
        self._last_mtime: float = 0.0
        self._breach_count: int = 0

    # ------------------------------------------------------------------
    # Domoticz callbacks
    # ------------------------------------------------------------------

    def onStart(self):
        Domoticz.Log("Zigbee Loop Monitor plugin starting.")

        # Parse parameters
        self._status_file    = Parameters["Mode1"].strip()
        self._poll_interval  = float(Parameters["Mode2"] or 5)
        self._warn_threshold = float(Parameters["Mode3"] or 3.5)
        self._err_threshold  = float(Parameters["Mode4"] or 5.0)
        self._debug          = (Parameters["Mode6"] == "Debug")

        if self._debug:
            Domoticz.Debugging(1)
            Domoticz.Debug(f"Status file : {self._status_file}")
            Domoticz.Debug(f"Poll interval: {self._poll_interval}s")
            Domoticz.Debug(f"Warn threshold: {self._warn_threshold}s")
            Domoticz.Debug(f"Error threshold: {self._err_threshold}s")

        # Create virtual devices (idempotent)
        _create_devices()

        # Heartbeat cadence governs how often onHeartbeat fires.
        # We set it to match the poll interval (min 1 s in Domoticz).
        Domoticz.Heartbeat(max(1, int(self._poll_interval)))

        Domoticz.Log("Zigbee Loop Monitor plugin started.")

    def onStop(self):
        Domoticz.Log("Zigbee Loop Monitor plugin stopping.")
        self._stop_event.set()
        if self._reader_thread and self._reader_thread.is_alive():
            self._reader_thread.join(timeout=10)
        Domoticz.Log("Zigbee Loop Monitor plugin stopped.")

    def onHeartbeat(self):
        """Called by Domoticz at every Heartbeat interval."""
        self._poll_status_file()

    def onDeviceRemoved(self, unit):
        Domoticz.Log(f"Device removed: unit {unit}")

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _poll_status_file(self):
        """Read the shared JSON status file and update Domoticz devices."""
        if not os.path.isfile(self._status_file):
            Domoticz.Debug(f"Status file not found: {self._status_file}")
            _update_status_device(UNIT_STATUS, 4, "No data – Zigbee plugin not running?")
            return

        try:
            mtime = os.path.getmtime(self._status_file)
        except OSError:
            return

        # Only re-parse if the file changed (avoid redundant updates)
        if mtime == self._last_mtime:
            Domoticz.Debug("Status file unchanged, skipping.")
            return
        self._last_mtime = mtime

        try:
            with open(self._status_file, "r") as fh:
                data = json.load(fh)
        except (OSError, json.JSONDecodeError) as exc:
            Domoticz.Error(f"Cannot read status file: {exc}")
            return

        self._process_sample(data)

    def _process_sample(self, data: dict):
        """
        Process a latency sample dict and push updates to Domoticz.

        Expected JSON schema written by the Zigbee plugin monitor:
        {
            "timestamp":     1712345678.0,   # float, time.time()
            "delay_s":       0.012,          # float, measured extra delay in seconds
            "interval_s":    1.0,            # float, nominal sleep interval
            "hardware_id":   3,              # int,   Domoticz hardware ID of the Zigbee plugin
            "breaches":      7               # int,   cumulative breach count (optional)
        }
        """
        delay_s: float = float(data.get("delay_s", 0.0))
        delay_ms: float = round(delay_s * 1000, 1)
        ts: float = float(data.get("timestamp", time.time()))
        hw_id: int = int(data.get("hardware_id", 0))
        remote_breaches: int = int(data.get("breaches", 0))

        age_s = time.time() - ts
        if age_s > 60:
            Domoticz.Log(f"Status file is {age_s:.0f}s old – Zigbee plugin may be stalled.")
            _update_status_device(UNIT_STATUS, 4, f"Stale data ({age_s:.0f}s old)")
            return

        # --- Latency custom sensor (value in ms) ---
        _update_custom_sensor(UNIT_LATENCY, delay_ms, "ms")

        # --- Cumulative breach counter ---
        if remote_breaches > self._breach_count:
            self._breach_count = remote_breaches
        _update_counter(UNIT_BLOCKED, self._breach_count)

        # --- Alert device ---
        if delay_s >= self._err_threshold:
            level = 4   # Domoticz alert: red
            text  = f"BLOCKED {delay_ms:.1f} ms (hw={hw_id})"
        elif delay_s >= self._warn_threshold:
            level = 2   # Domoticz alert: orange
            text  = f"Slow {delay_ms:.1f} ms (hw={hw_id})"
        else:
            level = 1   # Domoticz alert: green
            text  = f"OK {delay_ms:.1f} ms (hw={hw_id})"

        _update_status_device(UNIT_STATUS, level, text)

        Domoticz.Debug(f"Loop latency: {delay_ms:.1f} ms | breaches: {self._breach_count} | age: {age_s:.1f}s")


# ---------------------------------------------------------------------------
# Module-level Domoticz helpers
# ---------------------------------------------------------------------------

def _create_devices():
    """Create the three virtual devices if they do not already exist."""
    if UNIT_LATENCY not in Devices:
        Domoticz.Device(
            Name="Loop Latency",
            Unit=UNIT_LATENCY,
            TypeName="Custom",
            Options={"Custom": "1;ms"},
            Used=1,
        ).Create()
        Domoticz.Log("Created device: Loop Latency")

    if UNIT_BLOCKED not in Devices:
        Domoticz.Device(
            Name="Loop Blocked Count",
            Unit=UNIT_BLOCKED,
            Type=113,   # Counter Incremental
            Subtype=0,
            Used=1,
        ).Create()
        Domoticz.Log("Created device: Loop Blocked Count")

    if UNIT_STATUS not in Devices:
        Domoticz.Device(
            Name="Loop Status",
            Unit=UNIT_STATUS,
            TypeName="Alert",
            Used=1,
        ).Create()
        Domoticz.Log("Created device: Loop Status")


def _update_custom_sensor(unit: int, value: float, suffix: str = ""):
    if unit in Devices:
        svalue = f"{value:.1f}"
        Devices[unit].Update(nValue=0, sValue=svalue)


def _update_counter(unit: int, count: int):
    if unit in Devices:
        Devices[unit].Update(nValue=count, sValue=str(count))


def _update_status_device(unit: int, level: int, text: str):
    """
    Update an Alert device.

    level:  1=green, 2=yellow, 3=orange, 4=red, 5=grey
    """
    if unit in Devices:
        Devices[unit].Update(nValue=level, sValue=text)


# ---------------------------------------------------------------------------
# Domoticz plugin entry points (module-level)
# ---------------------------------------------------------------------------

_plugin = BasePlugin()


def onStart():
    _plugin.onStart()


def onStop():
    _plugin.onStop()


def onHeartbeat():
    _plugin.onHeartbeat()


def onDeviceRemoved(unit):
    _plugin.onDeviceRemoved(unit)
