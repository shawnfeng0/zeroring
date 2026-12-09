#pragma once

// Umbrella header exporting all portable zeroring core utilities, in-process rings,
// static SRAM wrappers, and single-block SHM engines.
//
// NOTE: `zeroring/posix_shm.h` (POSIX shm_open / mmap / Linux futex helpers) is
// intentionally NOT included here so bare-metal and RTOS builds remain free of
// `<sys/mman.h>` / `<fcntl.h>` dependencies. Include `<zeroring/posix_shm.h>`
// explicitly on Unix/Linux/macOS hosts when needed.

#include "chunk_pool.h"
#include "core/concepts.h"
#include "core/config.h"
#include "core/math.h"
#include "core/notifier.h"
#include "core/shared_handle.h"
#include "core/sync.h"
#include "core/types.h"
#include "dma_ring.h"
#include "latest_buffer.h"
#include "mpmc_ring.h"
#include "mpsc_ring.h"
#include "pubsub_ring.h"
#include "sharded_mpsc_ring.h"
#include "slot_pubsub_ring.h"
#include "spsc_ring.h"
#include "static_storage.h"
