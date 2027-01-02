/*
 * The Outpace engine as a shared library.
 *
 * One engine runs per process, on threads of its own. It serves the same HTTP API as
 * `outpace serve`; these functions only start and stop it. Every function may be called from any
 * thread. The library installs no signal handler at start, never exits the process and never
 * writes to the host's standard output. Do not use it in a process that then calls fork() without
 * exec().
 *
 * Strings are NUL-terminated UTF-8. `error`, when not NULL, receives a message of at most
 * `error_size` bytes including its NUL, and an empty string on success.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */
#ifndef OUTPACE_ENGINE_H
#define OUTPACE_ENGINE_H

#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

/* The interface this header describes. It changes only when a caller must change. */
#define OUTPACE_ABI_VERSION 1

#define OUTPACE_OK 0
#define OUTPACE_ERROR 1           /* `error` says why */
#define OUTPACE_ALREADY_RUNNING 2 /* outpace_start only; the running engine is untouched */
#define OUTPACE_NOT_RUNNING 3     /* outpace_stop only */

/* The interface the library implements. Compare it with OUTPACE_ABI_VERSION. */
unsigned int outpace_abi_version(void);

/* The engine version, such as "1.10.0". Never freed. */
const char *outpace_version(void);

/*
 * Start the engine and wait until it accepts connections.
 *
 * config_path  Config file to read, or NULL for none.
 * settings     Newline-separated `property=value` lines, as `outpace --set` takes them, or NULL.
 *              They outrank the config file and any OUTPACE_* environment variable. Set
 *              engine.data_dir and store.cache.dir on Android, which has no usable default.
 * log_path     File for the log, emptied first, or NULL for standard error.
 *
 * After outpace_stop() it can start again with other settings, except proxy.* and
 * identity.acestream.*, which keep their first value until the process ends.
 */
int outpace_start(const char *config_path, const char *settings, const char *log_path,
                  char *error, size_t error_size);

/*
 * Stop the engine and wait for its cleanup. Open HTTP requests get 3 seconds to finish. OUTPACE_ERROR means that it has stopped, but failed
 * while running or stopping.
 */
int outpace_stop(char *error, size_t error_size);

/* 1 while the engine runs, else 0. Waits for a start or stop in progress. */
int outpace_running(void);

#ifdef __cplusplus
}
#endif

#endif
