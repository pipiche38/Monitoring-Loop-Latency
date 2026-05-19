#!/usr/bin/env python3
# -*- coding: utf-8 -*-
#
# Domoticz Plugin: Async Loop Latency Monitor
#
# Spins up its own thread + asyncio event loop and measures how much extra
# time each asyncio.sleep() takes beyond its nominal duration.
# Because all Domoticz plugins share the same Python process and GIL,
# any plugin that blocks the GIL (heavy computation, synchronous I/O, etc.)
# will appear as increased latency here.
#
# Virtual devices created:
#   Unit 1 – "Last Latency"   Custom sensor, value in ms
#   Unit 2 – "Max Latency"    Custom sensor, peak value since last reset (ms)
#   Unit 3 – "Loop Status"    Alert  (Green=OK / Orange=Slow / Red=Blocked)
#   Unit 4 – "Breach Count"   Counter, cumulative threshold-breach events
#
# SPDX-License-Identifier: GPL-3.0 license
#
# Place this file in:
#   <domoticz>/plugins/AsyncLoopMonitor/plugin.py
#
"""
<plugin key="AsyncLoopMonitor"
        name="Async Loop Latency Monitor"
        author="pipiche38"
        version="1.0.0"
        externallink="https://github.com/pipiche38/Monitoring-Loop-Latency"
        wikilink=""
        description="Monitors asyncio event-loop latency to detect GIL contention across Domoticz plugins.">
    <params>
        <param field="Mode1"
               label="Measure interval (s)"
               width="80px"
               required="true"
               default="1.0"/>
        <param field="Mode2"
               label="Warning threshold (s)"
               width="80px"
               required="true"
               default="0.5"/>
        <param field="Mode3"
               label="Error threshold (s)"
               width="80px"
               required="true"
               default="3.5"/>
        <param field="Mode4"
               label="Heartbeat update interval (s)"
               width="80px"
               required="true"
               default="1"/>
        <param field="Mode6"
               label="Debug"
               width="100px">
            <options>
                <option label="True"  value="Debug"/>
                <option label="False" value="Normal" default="true"/>
            </options>
        </param>
    </params>
</plugin>
"""

import asyncio
import threading
import time
from collections import deque

import Domoticz  # type: ignore  (injected by Domoticz runtime)

# Domoticz injects these as module-level builtins.
Parameters: dict
Devices: dict

# ---------------------------------------------------------------------------
# Device unit numbers
# ---------------------------------------------------------------------------
UNIT_LAST_LATENCY = 1
UNIT_MAX_LATENCY  = 2
UNIT_STATUS       = 3
UNIT_BREACH_COUNT = 4


class BasePlugin:
    """
    Standalone asyncio loop latency monitor for Domoticz.

    Architecture
    ------------
    onStart
        └─► starts a daemon Thread running _thread_main()
                └─► creates a fresh asyncio event loop
                        └─► runs _monitor_coroutine() forever

    _monitor_coroutine()
        Every <interval> seconds:
          1. Record time before asyncio.sleep(interval)
          2. Record time after
          3. extra_delay = actual_elapsed - interval
          4. Push sample into a thread-safe deque

    onHeartbeat  (Domoticz main thread)
        └─► drains the deque, updates virtual devices

    onStop
        └─► signals the loop to stop, joins the thread
    """

    def __init__(self):
        self._interval:        float = 1.0
        self._warn_threshold:  float = 0.5
        self._err_threshold:   float = 3.5
        self._hb_interval:     int   = 5
        self._debug:           bool  = False
        self._loop_ready = threading.Event()

        # Shared state between the monitor thread and the Domoticz main thread.
        # deque is thread-safe for append / popleft.
        self._samples: deque = deque(maxlen=600)   # up to 10 min at 1 s interval

        self._breach_count: int   = 0
        self._max_latency:  float = 0.0

        self._stop_event:     threading.Event        = threading.Event()
        self._monitor_thread: threading.Thread | None = None
        self._loop:           asyncio.AbstractEventLoop | None = None

    # ------------------------------------------------------------------
    # Domoticz callbacks (called from the Domoticz main thread)
    # ------------------------------------------------------------------

    def onStart(self):
        Domoticz.Log("Async Loop Monitor: starting.")

        self._interval       = float(Parameters["Mode1"] or 1.0)
        self._warn_threshold = float(Parameters["Mode2"] or 0.5)
        self._err_threshold  = float(Parameters["Mode3"] or 3.5)
        self._hb_interval    = max(1, int(float(Parameters["Mode4"] or 5)))
        self._debug          = (Parameters["Mode6"] == "Debug")

        if self._debug:
            Domoticz.Debugging(1)
            Domoticz.Debug(f"Measure interval  : {self._interval}s")
            Domoticz.Debug(f"Warn threshold    : {self._warn_threshold}s")
            Domoticz.Debug(f"Error threshold   : {self._err_threshold}s")
            Domoticz.Debug(f"Heartbeat interval: {self._hb_interval}s")

        self._create_devices()

        # Tell Domoticz how often to fire onHeartbeat.
        Domoticz.Heartbeat(self._hb_interval)

        # Start the background monitor thread.
        self._stop_event.clear()
        self._monitor_thread = threading.Thread(
            target=self._thread_main,
            name="AsyncLoopMonitor",
            daemon=False,
        )
        self._monitor_thread.start()

        Domoticz.Log("Async Loop Monitor: monitor thread started.")

    def onStop(self):
        Domoticz.Log("Async Loop Monitor: stopping.")
        self._stop_event.set()
        self._loop_ready.wait(timeout=5)          # wait until _loop is assigned

        # Ask the asyncio loop to stop from the outside.
        if self._loop and self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)

        if self._monitor_thread and self._monitor_thread.is_alive():
            self._monitor_thread.join(timeout=10)

        Domoticz.Log("Async Loop Monitor: stopped.")

    def onHeartbeat(self):
        """
        Drain the sample deque and update Domoticz virtual devices.
        Called from the Domoticz main thread at every heartbeat.
        """
        if not self._samples:
            Domoticz.Debug("No new samples since last heartbeat.")
            return

        # Drain all samples accumulated since last heartbeat.
        samples = []
        while self._samples:
            samples.append(self._samples.popleft())

        last_delay_s = samples[-1]
        last_ms      = round(last_delay_s * 1000, 1)

        # Update peak latency.
        peak = max(samples)
        if peak > self._max_latency:
            self._max_latency = peak

        peak_ms = round(self._max_latency * 1000, 1)

        # Count new breaches in this batch.
        new_breaches = sum(1 for s in samples if s >= self._warn_threshold)
        self._breach_count += new_breaches

        # Determine alert level from the worst sample in this batch.
        worst = max(samples)
        if worst >= self._err_threshold:
            level = 4   # red
            text  = f"BLOCKED {round(worst*1000,1)} ms"
        elif worst >= self._warn_threshold:
            level = 2   # orange
            text  = f"Slow {round(worst*1000,1)} ms"
        else:
            level = 1   # green
            text  = f"OK {last_ms} ms"

        # Push updates to Domoticz devices.
        if UNIT_LAST_LATENCY in Devices:
            Devices[UNIT_LAST_LATENCY].Update(nValue=0, sValue=f"{last_ms:.1f}")

        if UNIT_MAX_LATENCY in Devices:
            Devices[UNIT_MAX_LATENCY].Update(nValue=0, sValue=f"{peak_ms:.1f}")

        if UNIT_STATUS in Devices:
            Devices[UNIT_STATUS].Update(nValue=level, sValue=text)

        if UNIT_BREACH_COUNT in Devices:
            Devices[UNIT_BREACH_COUNT].Update(
                nValue=self._breach_count,
                sValue=str(self._breach_count),
            )

        Domoticz.Debug(
            f"Heartbeat: last={last_ms}ms peak={peak_ms}ms "
            f"breaches={self._breach_count} samples={len(samples)}"
        )

    def onDeviceRemoved(self, unit):
        Domoticz.Log(f"Async Loop Monitor: device removed unit={unit}")

    # ------------------------------------------------------------------
    # Background thread
    # ------------------------------------------------------------------

    def _thread_main(self):
        """
        Entry point for the monitor thread.
        Creates a fresh asyncio event loop (exactly as the Zigbee plugin does),
        runs the monitor coroutine, then cleans up.
        """
        Domoticz.Log("Async Loop Monitor: event loop thread starting.")
                
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)

        self._loop_ready.set()                    # signal that _loop is assigned

        try:
            self._loop.run_until_complete(self._monitor_coroutine())
        except Exception as e:
            Domoticz.Error(f"Async Loop Monitor: loop error: {e}")
        finally:
            if not self._loop.is_closed():
                self._loop.close()
            Domoticz.Log("Async Loop Monitor: event loop thread stopped.")

    async def _monitor_coroutine(self):
        """
        Measures asyncio event-loop latency forever.

        Technique: schedule asyncio.sleep(interval), measure the wall-clock
        time actually elapsed. The surplus is time the GIL was held by another
        thread (or the loop was blocked by synchronous work).
        """
        Domoticz.Log(
            f"Async Loop Monitor: coroutine running "
            f"(interval={self._interval}s, "
            f"warn={self._warn_threshold}s, "
            f"error={self._err_threshold}s)"
        )

        while not self._stop_event.is_set():
            t_before = time.monotonic()

            try:
                await asyncio.sleep(self._interval)
            except asyncio.CancelledError:
                break

            extra_delay = time.monotonic() - t_before - self._interval

            # Push to the shared deque (thread-safe).
            self._samples.append(extra_delay)

            # Log immediately for severe cases; heartbeat handles the devices.
            if extra_delay >= self._err_threshold:
                Domoticz.Error(
                    f"Async Loop Monitor: GIL blocked for {extra_delay:.3f}s"
                )
            elif extra_delay >= self._warn_threshold:
                Domoticz.Log(
                    f"Async Loop Monitor: GIL slow for {extra_delay:.3f}s"
                )
            else:
                Domoticz.Debug(f"Async Loop Monitor: latency {extra_delay*1000:.1f}ms")

        Domoticz.Log("Async Loop Monitor: coroutine exiting.")

    # ------------------------------------------------------------------
    # Device helpers
    # ------------------------------------------------------------------

    def _create_devices(self):
        """Create virtual devices if they do not already exist."""
        if UNIT_LAST_LATENCY not in Devices:
            Domoticz.Device(
                Name="Last Latency",
                Unit=UNIT_LAST_LATENCY,
                TypeName="Custom",
                Options={"Custom": "1;ms"},
                Used=1,
            ).Create()
            Domoticz.Log("Created device: Last Latency")

        if UNIT_MAX_LATENCY not in Devices:
            Domoticz.Device(
                Name="Max Latency",
                Unit=UNIT_MAX_LATENCY,
                TypeName="Custom",
                Options={"Custom": "1;ms"},
                Used=1,
            ).Create()
            Domoticz.Log("Created device: Max Latency")

        if UNIT_STATUS not in Devices:
            Domoticz.Device(
                Name="Loop Status",
                Unit=UNIT_STATUS,
                TypeName="Alert",
                Used=1,
            ).Create()
            Domoticz.Log("Created device: Loop Status")

        if UNIT_BREACH_COUNT not in Devices:
            Domoticz.Device(
                Name="Breach Count",
                Unit=UNIT_BREACH_COUNT,
                Type=113,   # Counter Incremental
                Subtype=0,
                Used=1,
            ).Create()
            Domoticz.Log("Created device: Breach Count")


# ---------------------------------------------------------------------------
# Domoticz module-level entry points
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
