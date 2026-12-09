"""Write the large benchmark bundle to .bench/large.zarr.

The bundle holds four continuous channels at 30 kHz for 10 minutes with
levels, and one event channel of 1,000,000 events with labels, a mean
waveform for each label, and count levels. Channel 3 states three runs
separated by gaps. The generator seeds every random draw from SEED, so each
run writes the same samples and events. The writer replaces an existing
bundle at the output path.

Usage: python scripts/build-bench-bundle.py [--output PATH]
       (in an environment that has installed scripts/requirements.txt)

The Makefile target bench-data runs it. Set TSZARR_BENCH_BUNDLE to the output
path to run the large benchmarks.
"""

import argparse
import time
import warnings
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import numpy.typing as npt

import timeseries_zarr as tsz

SEED = 20261029
CHANNEL_COUNT = 4
RATE_HZ = 30_000.0
SECONDS = 600
SAMPLE_COUNT = int(RATE_HZ) * SECONDS
WINDOW_SAMPLES = 300_000
QUANTUM_UV = 0.25
EVENT_COUNT = 1_000_000
LABEL_NAMES = ("unit 1", "unit 2", "unit 3", "unit 4")
WAVEFORM_SAMPLES = 32
WAVEFORM_EVENT_SAMPLE = 8
MICROSECONDS_PER_SECOND = 1_000_000
REFERENCE_TIME = datetime(2024, 3, 14, 14, 15, tzinfo=UTC)
REFERENCE_US = int(REFERENCE_TIME.timestamp()) * MICROSECONDS_PER_SECOND
RUN_CHANNEL = 3
RUN_COUNT = 3
RUN_GAPS_S = (2, 5)
DEFAULT_OUTPUT = Path(__file__).resolve().parents[1] / ".bench" / "large.zarr"

warnings.filterwarnings(
    "ignore",
    message="Consolidated metadata is currently not part",
    category=UserWarning,
)


@dataclass(frozen=True, slots=True)
class ChannelInfo:
    """Metadata of one continuous benchmark channel."""

    id: str
    name: str
    unit: str

    def rate_hz(self) -> float:
        """Return the sample rate."""
        return RATE_HZ

    def start_us(self) -> int:
        """Return the time of the first sample."""
        return REFERENCE_US

    def num_samples(self) -> int:
        """Return the number of recorded samples."""
        return SAMPLE_COUNT


class RunsChannelInfo(ChannelInfo):
    """A channel that records in runs separated by pauses."""

    def runs(self) -> list[tsz.Run]:
        """Return the runs in time order.

        Each run holds an equal share of the samples. A pause from
        RUN_GAPS_S follows each run but the last.
        """
        length = SAMPLE_COUNT // RUN_COUNT
        runs = []
        start_us = REFERENCE_US
        for index in range(RUN_COUNT):
            runs.append(tsz.Run(start_us, length))
            span_us = length * MICROSECONDS_PER_SECOND // int(RATE_HZ)
            if index < len(RUN_GAPS_S):
                gap_us = RUN_GAPS_S[index] * MICROSECONDS_PER_SECOND
                start_us += span_us + gap_us
        return runs


class BenchSource:
    """Every continuous channel, served in windows of (rows, channels)."""

    def __init__(self) -> None:
        """Describe the channels."""
        self._channels: list[ChannelInfo] = []
        for index in range(CHANNEL_COUNT):
            kind = RunsChannelInfo if index == RUN_CHANNEL else ChannelInfo
            self._channels.append(
                kind(f"ch{index}", f"channel {index}", "uV")
            )

    def channels(self) -> Sequence[ChannelInfo]:
        """Return the channels in channel order."""
        return self._channels

    def iter_windows(self) -> Iterator[npt.NDArray[np.float32]]:
        """Yield the samples as windows of (rows, channels)."""
        for start in range(0, SAMPLE_COUNT, WINDOW_SAMPLES):
            stop = min(start + WINDOW_SAMPLES, SAMPLE_COUNT)
            yield make_window(start, stop)


def make_window(start: int, stop: int) -> npt.NDArray[np.float32]:
    """Return the samples [start, stop) of every channel.

    Each channel is a sine of its own frequency plus noise, quantized to
    QUANTUM_UV as an analog-to-digital converter gives, so Zstd compresses
    it. The noise of a window depends on SEED and the window start only.

    Args:
        start: The index of the first sample.
        stop: The index after the last sample.

    Returns:
        A float32 array of (stop - start, CHANNEL_COUNT).
    """
    rng = np.random.default_rng([SEED, start])
    time_s = np.arange(start, stop) / RATE_HZ
    frequencies = 5.0 * (1 + np.arange(CHANNEL_COUNT))
    sine = 100.0 * np.sin(2 * np.pi * np.outer(time_s, frequencies))
    noise = rng.standard_normal((stop - start, CHANNEL_COUNT)) * 20.0
    quantized = np.round((sine + noise) / QUANTUM_UV) * QUANTUM_UV
    return quantized.astype(np.float32)


class BenchEvents:
    """An event channel of EVENT_COUNT labeled events."""

    id = "events"
    name = "events"
    unit = "uV"

    def __init__(self) -> None:
        """Draw the sorted event times and the labels."""
        rng = np.random.default_rng([SEED, EVENT_COUNT])
        span_us = SECONDS * MICROSECONDS_PER_SECOND
        times = rng.integers(0, span_us, EVENT_COUNT, dtype=np.int64)
        times.sort()
        self._times = times + REFERENCE_US
        self._labels = rng.integers(
            0, len(LABEL_NAMES), EVENT_COUNT, dtype=np.uint16
        )
        shape = np.sin(np.linspace(0.0, 2 * np.pi, WAVEFORM_SAMPLES))
        scales = 50.0 * (1 + np.arange(len(LABEL_NAMES)))
        self._waveforms = np.outer(scales, shape).astype(np.float32)

    def num_events(self) -> int:
        """Return the number of events."""
        return EVENT_COUNT

    def columns(self) -> frozenset[tsz.EventColumn]:
        """Return the optional columns of the channel."""
        return frozenset({"labels", "waveform_mean"})

    def label_names(self) -> list[str]:
        """Return the name of each label category."""
        return list(LABEL_NAMES)

    def num_labels(self) -> int:
        """Return the number of label categories."""
        return len(LABEL_NAMES)

    def max_duration_us(self) -> None:
        """Return None, as the channel has no durations."""
        return None

    def text_width(self) -> int:
        """Return 0, as the channel has no text."""
        return 0

    def read_events(self, start: int, stop: int) -> npt.NDArray[np.int64]:
        """Return the times of events [start, stop)."""
        return self._times[start:stop]

    def read_labels(self, start: int, stop: int) -> npt.NDArray[np.uint16]:
        """Return the labels of events [start, stop)."""
        return self._labels[start:stop]

    def read_durations(self, start: int, stop: int) -> npt.NDArray[np.int64]:
        """Raise, as the channel has no durations."""
        raise NotImplementedError("the channel has no durations")

    def read_text(self, start: int, stop: int) -> list[str]:
        """Raise, as the channel has no text."""
        raise NotImplementedError("the channel has no text")

    def read_channel_ids(self, start: int, stop: int) -> list[list[str]]:
        """Raise, as the channel has no channels column."""
        raise NotImplementedError("the channel has no channels column")

    def waveform_mean(self) -> npt.NDArray[np.float32]:
        """Return the mean snippet of each label."""
        return self._waveforms

    def waveform_period_us(self) -> float:
        """Return the microseconds between snippet samples."""
        return MICROSECONDS_PER_SECOND / RATE_HZ

    def waveform_event_sample(self) -> int:
        """Return the index of the snippet sample at the event time."""
        return WAVEFORM_EVENT_SAMPLE


def parse_args() -> argparse.Namespace:
    """Return the parsed command line."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help="bundle directory (default: .bench/large.zarr)",
    )
    return parser.parse_args()


def main() -> None:
    """Write the benchmark bundle."""
    output = parse_args().output
    output.parent.mkdir(parents=True, exist_ok=True)
    begin = time.perf_counter()
    tsz.write_bundle(
        [BenchSource()],
        [BenchEvents()],
        output_path=output,
        opts=tsz.WriteOpts(write_var=True),
        recording=tsz.RecordingMeta(reference_time=REFERENCE_TIME),
    )
    elapsed = time.perf_counter() - begin
    print(f"wrote {output} with timeseries-zarr {tsz.__version__}")
    print(f"write_bundle: {elapsed:.1f} s")


if __name__ == "__main__":
    main()
