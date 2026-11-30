# ShareFile
This will help to send large files easily.

# DirectDrop

Send large files (1GB, 10GB, or more) directly from browser to browser with **zero cloud storage**.

DirectDrop uses **WebRTC (`RTCDataChannel`)** for end-to-end encrypted peer-to-peer streaming and the **File System Access API** to write incoming chunks straight to disk, keeping RAM usage flat regardless of file size.

## Features

- **No Cloud Storage or File Size Limits:** Files stream directly between devices; the server only handles the initial handshake.
- **Low Memory Footprint:** 64KB chunking with `bufferedAmount` backpressure control and direct-to-disk streaming.
- **Pause & Resume:** Synced pause/resume controls across both peers.
- **Automatic Reconnection:** Recovers from dropped connections and resumes from the exact byte written to disk.
- **Live Speed & Progress:** Real-time transfer rate (MB/s) and progress tracking.

## How It Works

1. Both peers join the same room via **Socket.io** (signaling only).
2. Browsers exchange SDP offers/answers and ICE candidates (using Google's public STUN server) to establish a direct **WebRTC** connection.
3. The sender slices the file into 64KB chunks and streams them over `RTCDataChannel`.
4. The receiver writes each chunk directly to the local hard drive via `showSaveFilePicker()`.

## Quick Start

### Prerequisites
- [Node.js](https://nodejs.org/) v18 or higher
- A Chromium-based browser (Chrome, Edge, Brave, or Opera)

### Installation

```bash
git clone [https://github.com/](https://github.com/)<your-username>/directdrop.git
cd directdrop
npm install
npm start
