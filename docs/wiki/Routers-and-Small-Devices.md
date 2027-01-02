# Routers and Small Devices

Outpace runs on routers, NAS boxes and single-board computers, but they have far less RAM
and flash than a server. This page collects what changes on them.

## Which binary

| Device | Use |
| --- | --- |
| OpenWrt router | The [OpenWrt installer](#openwrt) below. It picks the right build. |
| Raspberry Pi 2/3/4/5, most ARM NAS boxes | `armv7-unknown-linux-musleabihf` (32-bit) or `aarch64-unknown-linux-musl` (64-bit OS) from [Installation](Installation#release-binaries). |
| Raspberry Pi Zero/1 | `arm-unknown-linux-musleabihf` (ARMv6). |
| RISC-V boards | `riscv64gc-unknown-linux-musl`. |
| x86 mini PC or appliance | `x86_64-unknown-linux-musl`. |

All Linux release binaries are static (musl), so they run on any distribution, including
ones without glibc. Check [Installation](Installation#release-binaries) for which other
architectures a release has.

## Memory settings

On a TV box, leave room for the player, video decoder and operating system. Start with one
source. Viewers of the same session share its media, but each connection still needs socket
buffers and can keep data in flight.

| Variable | Default | Small device |
| --- | --- | --- |
| `OUTPACE_MAX_SESSIONS` | `0` (unlimited) | `1` |
| `OUTPACE_SEED_STORE_BYTES` | 128 MiB | `33554432` (32 MiB) |
| `OUTPACE_PREBUFFER_BYTES` | 128 MiB | `16777216` (16 MiB) |
| `OUTPACE_SESSION_BUFFER` | `256` | `64` |
| `OUTPACE_CACHE_TYPE` | `memory` | `disk`, on USB or other external storage only |

- On 32-bit systems each in-memory pool is capped at about 512 MiB whatever you set.
- Don't put `OUTPACE_CACHE_DIR` on the router's internal flash: the cache is rewritten
  constantly and wears flash out. Use USB storage, or keep the memory cache with a small seed
  store.
- See [Configuration](Configuration) for every setting.

### Choosing a playback budget

These are manual starting points. Choose by available memory during playback. A TV running
the player and engine together may have less headroom than a router with the same RAM.

| Setting | Constrained TV or router | Larger TV box or single-board computer |
| --- | ---: | ---: |
| `OUTPACE_MAX_SESSIONS` | `1` | `1` |
| `OUTPACE_SEED_STORE_BYTES` | `33554432` (32 MiB) | `67108864` (64 MiB) |
| `OUTPACE_PREBUFFER_BYTES` | `8388608` (8 MiB) | `16777216` (16 MiB) |
| `OUTPACE_SESSION_RING_BYTES` | `8388608` (8 MiB) | `16777216` (16 MiB) |
| `OUTPACE_HLS_WINDOW_SEGMENTS` | `6` | `8` |

At 8 Mbit/s, 8 MiB holds about 8.4 seconds of media. At 16 Mbit/s it holds about
4.2 seconds. Startup reserves about one eighth of that capacity for incoming data.
Short converter writes can hit the entry limit first. With `OUTPACE_SESSION_BUFFER=64`,
2,048 writes of 1,504 bytes hold only about 3.1 seconds at 8 Mbit/s. If retained
bytes stay below the cap, check the entry limit before increasing the byte budget.
If a burst fills the ring before the player drains the initial media, playback can
skip ahead even during startup. A smaller startup buffer can mean waiting for more live media before the
first HLS playlist appears. Keep the startup segment count at or below the window size.

HLS also keeps completed segments and builds the next one. At 8 Mbit/s with five-second
segments, six completed segments average about 30 MB and eight about 40 MB per packager.
A shorter window gives a slow player less time to fetch each segment. With only four
segments, uneven durations can also leave too little history for the `EXT-X-START`
hint. Six gives more room for variation. If your player
supports direct TS, try that first to avoid this cost.

These figures describe media payloads. Check peak process memory during startup, after
a reconnect and with the highest bitrate you expect to play. Leave headroom for variable
bitrates, conversion and other applications before allowing a second source.

## OpenWrt

The repository's
[`packaging/openwrt/`](https://github.com/outpace-stream/outpace-engine/tree/main/packaging/openwrt)
directory has a procd service, a UCI configuration with the small-device settings above, and an
installer. It is tested under procd on OpenWrt 24.10.

Download the repository to the router, then run the installer as root with the release you
want. The installer and its files come from the repository; the binary comes from the release:

```sh
cd /tmp
wget -O outpace-src.tar.gz https://github.com/outpace-stream/outpace-engine/archive/refs/heads/main.tar.gz
tar -xzf outpace-src.tar.gz
sh outpace-engine-main/packaging/openwrt/install.sh 1.9.0
```

The installer:

- reads the router's architecture from `/etc/openwrt_release` and downloads the matching release
  archive;
- checks the archive against `SHA256SUMS`;
- installs `/usr/bin/outpace`, `/etc/init.d/outpace` and `/etc/config/outpace`, and creates an
  unprivileged `outpace` user;
- leaves the service disabled.

To install a binary you already have, run `install.sh --binary /path/to/outpace` instead.
Running the installer again upgrades the binary and keeps your configuration.

| OpenWrt architecture | Release build |
| --- | --- |
| `x86_64` | `x86_64-unknown-linux-musl` |
| `aarch64_*` | `aarch64-unknown-linux-musl` |
| `arm_*` with VFP/NEON (e.g. `arm_cortex-a7_neon-vfpv4`) | `armv7-unknown-linux-musleabihf` |
| `arm_arm1176jzf-s_vfp` | `arm-unknown-linux-musleabihf` |
| `riscv64_*` | `riscv64gc-unknown-linux-musl` |

Only releases that ship an architecture's build can be installed on it. Every release from
1.0.0 on ships all five.

MIPS routers (for example MT7621 or ath79 boards) are not supported. Most have too little
flash and RAM for Outpace, and Rust supports MIPS only as a tier 3 target.

Enable and start it:

```sh
uci set outpace.main.enabled=1
uci commit outpace
/etc/init.d/outpace enable
/etc/init.d/outpace start
logread -e outpace
```

- Edit `/etc/config/outpace` to change settings, then run `/etc/init.d/outpace restart`. The
  named options cover the common settings. Anything else goes in `list env 'NAME=value'`.
- The API listens on `127.0.0.1:6878`. To reach it from the LAN, set `option bind` to the
  router's LAN address, for example `192.168.1.1:6878`. Never bind it on the WAN. The API has no
  password, and (from v1.6.0) anyone who can reach it can change every setting and run any
  program already on the router as the `outpace` user, so allow TCP 6878 only from devices you
  trust. See [Exposing the API safely](Deployment#exposing-the-api-safely).
- `/etc/outpace` holds the node identity and broadcast keys. It and the binary are kept across
  `sysupgrade`.
- To take part as a full peer, open TCP 8621 on the WAN in the firewall, or turn on
  [port mapping](NAT-and-Port-Mapping) on a router that runs UPnP.

## pfSense and OPNsense

These run FreeBSD. The FreeBSD x86_64 binary covers them. Treat a
firewall carefully: keep the API on `127.0.0.1` and open only the peer port.

## Related pages

- [Installation](Installation): every binary and image.
- [Deployment](Deployment): systemd, Docker Compose and reverse proxies.
- [NAT and Port Mapping](NAT-and-Port-Mapping): making the peer port reachable.
- [OpenWrt Router](OpenWrt-Router): a reported setup on an ASUS TUF-AX6000.
- [NanoPi Zero2 with DietPi](NanoPi-Zero2-DietPi): a reported single-board computer setup under systemd.
