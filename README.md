# http-relay - HTTP Streaming Proxy
A high-performance HTTP/1.1 streaming proxy written in Rust using Tokio.

## Overview
Sometimes MPEG-TS streams are distributed over HTTP. These streams can't be distributed over conventional CDNs. http-relay allows multiple clients to consume the same upstream stream without creating multiple connections to the source. When no clients are connected, no upstream connections are made.

## Features
- **Stream Multiplexing**: Multiple clients can consume the same stream with a single upstream connection
- **Lazy Loading**: Streams are only fetched when clients request them
- **Automatic Cleanup**: Upstream connections close when no clients are connected
- **Configurable**: Streams configured via M3U file
- **Secure streaming**: By using path prefix it's super easy to enable secure link protection via nginx

## Configuration
### Environment Variables

- `HTTP_RELAY_PORT`: Server listening port (default: `8081`)
- `HTTP_RELAY_CONF`: Path to streams configuration file (default: `streams.m3u`)
- `HTTP_RELAY_PREFIX`: Optional URL path prefix for all streams (e.g., `foobar1`)

### Stream Configuration
Create a `streams.m3u` file with your stream definitions in M3U format:

```m3u
#EXTM3U
#EXTINF:-1 tvg-id="1234",Channel 1
http://upstream:8080/app/1234
#EXTINF:-1 tvg-id="1235",Channel 2
http://upstream:8080/app/1235
#EXTINF:-1 tvg-id="1236",Channel 3
http://upstream:8080/app/1236
```

- `tvg-id`: The stream identifier used in the URL path (maps to the stream ID)
- The line after `#EXTINF` contains the full upstream URL to fetch the stream from
- Channel names after the comma are for documentation purposes only

## Building from Source
```bash
cd http-relay

cargo build --release
```

## Running
Default configuration:
```bash
http-relay
```

With custom port:
```bash
HTTP_RELAY_PORT=9000 http-relay
```

With custom config file:
```bash
HTTP_RELAY_CONF=/path/to/streams.m3u http-relay
```

With URL prefix:
```bash
HTTP_RELAY_PREFIX=foobar1 http-relay
```

Multiple options:
```bash
HTTP_RELAY_PORT=9000 HTTP_RELAY_PREFIX=foobar1 HTTP_RELAY_CONF=/path/to/streams.m3u http-relay
```

## Usage
Once running, clients can connect to streams using:

**Without PREFIX:**
```
http://localhost:8081/{stream_id}
```

**With PREFIX (e.g., PREFIX=foobar1):**
```
http://localhost:8081/{prefix}/{stream_id}
```

### Examples
Without prefix - to access the stream with `tvg-id="1234"`:
```
http://localhost:8081/1234
```

With prefix `foobar1` - to access the same stream:
```
http://localhost:8081/foobar1/1234
```

The server will:
1. Look up the stream ID (from `tvg-id`) in the M3U configuration
2. Connect to the upstream URL if not already connected
3. Broadcast each buffer to all connected clients
4. Close the upstream connection when the last client disconnects
