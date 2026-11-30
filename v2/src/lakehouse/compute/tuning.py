"""Wave and chunk sizes of the tracking scorers (telemetry spec A6, A7).

A size in this module bounds the memory of one library call and the time between two stop checks. It never changes an
output value: the unit tests of the scorers prove that the values are the same at every size. So this module is INFRA
for the compute input key (`input_key.INFRA_MODULES`), and a new size does not re-compute a match.

Measured on the largest gradientsports match of the Mac lake on 2026-11-26 (254 242 frames; each run a process of its
own under `/usr/bin/time -l`; telemetry plan Task 22 Step 5):

- pitch_control with (`WAVE_FRAMES`, `MAX_FRAMES_PER_CHUNK`) = (1024, 256), (2048, 512) and (4096, 1024): 123.7, 122.8
  and 122.1 s; peak resident memory 10.36, 10.57 and 10.32 GB;
- shape_graphs with `SHAPE_CHUNK_FRAMES` = 1000, 5000 and 20 000: 333.2, 332.1 and 332.9 s; peak 10.28, 10.99 and
  10.51 GB.

So a size moves neither the time nor the peak: the peak is the frame build of the match, not a scorer call. The
values below stay. What they set is the time between two stop checks: about 1 s for a wave and about 7 s for a
shape chunk on that machine.
"""

from __future__ import annotations

from typing import Final

__all__ = ["MAX_FRAMES_PER_CHUNK", "SHAPE_CHUNK_FRAMES", "WAVE_FRAMES"]

#: pitch_control: the frames of one request wave. The scorer keeps the grid mean of each surface of a wave and drops
#: the surfaces (about 12.8 kB each), and it checks for a stop before each wave.
WAVE_FRAMES: Final = 2048
#: pitch_control: the most distinct frames of one kernel call inside a wave (`max_frames_per_chunk` of silly-kicks).
#: It bounds the intermediate arrays of the kernel.
MAX_FRAMES_PER_CHUNK: Final = 512
#: shape_graphs: the whole frames of one `compute_shape_graphs` call. The scorer checks for a stop before each chunk.
SHAPE_CHUNK_FRAMES: Final = 5000
