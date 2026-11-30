const socket = io();

const CHUNK_SIZE = 64 * 1024; // 64KB chunks
const MAX_BUFFERED_AMOUNT = 1024 * 1024; // Pause sending when buffer > 1MB

let peerConnection = null;
let dataChannel = null;
let currentRoom = '';
let isInitiator = false;
let reconnectTimer = null;

// Transfer state
let selectedFile = null;
let activeTransferId = null;
let isPaused = false;
let resumeResolver = null;
let streamRunId = 0;

// Receiver state
let incomingMeta = null;
let writableStream = null;
let receivedBytes = 0;
let writeQueue = Promise.resolve();

// Speed tracking
let lastSpeedTime = 0;
let lastSpeedBytes = 0;

// DOM elements
const roomInput = document.getElementById('roomInput');
const joinBtn = document.getElementById('joinBtn');
const statusEl = document.getElementById('status');
const senderBox = document.getElementById('senderBox');
const fileInput = document.getElementById('fileInput');
const sendBtn = document.getElementById('sendBtn');
const receiverBox = document.getElementById('receiverBox');
const incomingInfo = document.getElementById('incomingInfo');
const acceptBtn = document.getElementById('acceptBtn');
const progressBar = document.getElementById('progressBar');
const progressLabel = document.getElementById('progressLabel');
const speedLabel = document.getElementById('speedLabel');
const pauseBtn = document.getElementById('pauseBtn');
const resumeBtn = document.getElementById('resumeBtn');

const rtcConfig = {
  iceServers: [{ urls: 'stun:stun.l.google.com:19302' }]
};

function setStatus(msg) {
  statusEl.textContent = `Status: ${msg}`;
}

function formatBytes(bytes) {
  if (bytes >= 1e9) return `${(bytes / 1e9).toFixed(2)} GB`;
  if (bytes >= 1e6) return `${(bytes / 1e6).toFixed(1)} MB`;
  return `${(bytes / 1e3).toFixed(1)} KB`;
}

function updateProgress(transferred, total) {
  const percent = total > 0 ? Math.min(100, (transferred / total) * 100) : 0;
  progressBar.value = percent;
  progressLabel.textContent = `Progress: ${percent.toFixed(1)}% (${formatBytes(transferred)} / ${formatBytes(total)})`;

  const now = performance.now();
  if (lastSpeedTime === 0) {
    lastSpeedTime = now;
    lastSpeedBytes = transferred;
    return;
  }

  const elapsedSec = (now - lastSpeedTime) / 1000;
  if (elapsedSec >= 0.5) {
    const bytesPerSec = Math.max(0, (transferred - lastSpeedBytes) / elapsedSec);
    const mbps = (bytesPerSec / 1e6).toFixed(1);
    speedLabel.textContent = `${mbps} MB/s`;
    lastSpeedTime = now;
    lastSpeedBytes = transferred;
  }
}

function setPauseControls(active, paused) {
  pauseBtn.disabled = !active || paused;
  resumeBtn.disabled = !active || !paused;
}

// --- 1. Room & Signaling ---

joinBtn.onclick = () => {
  currentRoom = roomInput.value.trim();
  if (!currentRoom) return;
  socket.emit('join-room', currentRoom);
};

socket.on('connect', () => {
  if (currentRoom) {
    setStatus('Signaling reconnected. Rejoining room...');
    socket.emit('join-room', currentRoom);
  }
});

socket.on('room-full', () => setStatus('Room is full (max 2 peers).'));

socket.on('joined', (data) => {
  isInitiator = data.isInitiator;
  setStatus(isInitiator ? 'Joined room. Waiting for peer...' : 'Joined room. Connecting...');
  rebuildPeerConnection();
});

socket.on('peer-joined', async () => {
  isInitiator = true;
  rebuildPeerConnection();
  await createAndSendOffer();
});

socket.on('reconnect-request', async () => {
  setStatus('Peer requested reconnection. Rebuilding tunnel...');
  rebuildPeerConnection();
  if (isInitiator) {
    await createAndSendOffer();
  }
});

socket.on('signal', async (data) => {
  if (!peerConnection) rebuildPeerConnection();

  if (data.sdp) {
    await peerConnection.setRemoteDescription(new RTCSessionDescription(data.sdp));
    if (data.sdp.type === 'offer') {
      const answer = await peerConnection.createAnswer();
      await peerConnection.setLocalDescription(answer);
      socket.emit('signal', { roomId: currentRoom, data: { sdp: answer } });
    }
  } else if (data.candidate) {
    try {
      await peerConnection.addIceCandidate(new RTCIceCandidate(data.candidate));
    } catch (err) {
      console.warn('Ignored stale ICE candidate', err);
    }
  }
});

// --- 2. WebRTC Connection & Auto-Reconnect ---

function rebuildPeerConnection() {
  clearTimeout(reconnectTimer);
  streamRunId++;

  if (dataChannel) {
    dataChannel.onopen = dataChannel.onclose = dataChannel.onmessage = null;
    dataChannel.close();
  }
  if (peerConnection) {
    peerConnection.onicecandidate = peerConnection.onconnectionstatechange = null;
    peerConnection.close();
  }

  peerConnection = new RTCPeerConnection(rtcConfig);

  peerConnection.onicecandidate = (event) => {
    if (event.candidate) {
      socket.emit('signal', { roomId: currentRoom, data: { candidate: event.candidate } });
    }
  };

  peerConnection.onconnectionstatechange = () => {
    const state = peerConnection.connectionState;
    if (state === 'disconnected' || state === 'failed') {
      setStatus('Connection dropped. Attempting automatic reconnect...');
      setPauseControls(false, false);

      clearTimeout(reconnectTimer);
      reconnectTimer = setTimeout(() => {
        if (peerConnection.connectionState !== 'connected') {
          socket.emit('reconnect-request', currentRoom);
          if (isInitiator) {
            rebuildPeerConnection();
            createAndSendOffer();
          }
        }
      }, 3000);
    } else if (state === 'connected') {
      clearTimeout(reconnectTimer);
    }
  };

  if (isInitiator) {
    dataChannel = peerConnection.createDataChannel('fileTransfer');
    setupDataChannel(dataChannel);
  } else {
    peerConnection.ondatachannel = (event) => {
      dataChannel = event.channel;
      setupDataChannel(dataChannel);
    };
  }
}

async function createAndSendOffer() {
  const offer = await peerConnection.createOffer();
  await peerConnection.setLocalDescription(offer);
  socket.emit('signal', { roomId: currentRoom, data: { sdp: offer } });
}

function setupDataChannel(channel) {
  channel.binaryType = 'arraybuffer';
  channel.bufferedAmountLowThreshold = 256 * 1024;

  channel.onopen = async () => {
    setStatus('Direct P2P connection open!');
    senderBox.classList.remove('hidden');

    // Auto-resume if receiver has an unfinished file stream open
    if (incomingMeta && writableStream && receivedBytes < incomingMeta.size) {
      await writeQueue;
      setStatus(`Reconnected! Resuming from ${formatBytes(receivedBytes)}...`);
      channel.send(JSON.stringify({
        type: 'resume-from',
        transferId: incomingMeta.transferId,
        offset: receivedBytes
      }));
      setPauseControls(true, isPaused);
    }
  };

  channel.onclose = () => {
    streamRunId++;
    if (resumeResolver) resumeResolver();
    setStatus('P2P channel closed. Waiting to reconnect...');
  };

  channel.onmessage = (event) => {
    if (typeof event.data === 'string') {
      handleControlMessage(JSON.parse(event.data));
    } else {
      handleFileChunk(event.data);
    }
  };
}

// --- 3. Pause & Resume Controls ---

pauseBtn.onclick = () => {
  isPaused = true;
  setPauseControls(true, true);
  setStatus('Transfer paused.');
  speedLabel.textContent = '0 MB/s';
  if (dataChannel?.readyState === 'open') {
    dataChannel.send(JSON.stringify({ type: 'pause' }));
  }
};

resumeBtn.onclick = () => {
  isPaused = false;
  lastSpeedTime = 0;
  setPauseControls(true, false);
  setStatus('Resuming transfer...');
  if (resumeResolver) {
    resumeResolver();
    resumeResolver = null;
  }
  if (dataChannel?.readyState === 'open') {
    dataChannel.send(JSON.stringify({ type: 'resume' }));
  }
};

// --- 4. Control Messages ---

function handleControlMessage(msg) {
  if (msg.type === 'meta') {
    incomingMeta = msg;
    receivedBytes = 0;
    lastSpeedTime = 0;
    incomingInfo.textContent = `${msg.name} (${formatBytes(msg.size)})`;
    receiverBox.classList.remove('hidden');
    setStatus('Incoming file offer. Click Accept to choose save location.');
  } else if (msg.type === 'ready') {
    isPaused = false;
    lastSpeedTime = 0;
    setPauseControls(true, false);
    setStatus('Peer accepted. Streaming file...');
    streamFileToPeer(0);
  } else if (msg.type === 'resume-from') {
    if (selectedFile && activeTransferId === msg.transferId) {
      lastSpeedTime = 0;
      setStatus(`Reconnected! Resuming from ${formatBytes(msg.offset)}...`);
      setPauseControls(true, isPaused);
      streamFileToPeer(msg.offset);
    }
  } else if (msg.type === 'pause') {
    isPaused = true;
    setPauseControls(true, true);
    speedLabel.textContent = '0 MB/s';
    setStatus('Peer paused the transfer.');
  } else if (msg.type === 'resume') {
    isPaused = false;
    lastSpeedTime = 0;
    setPauseControls(true, false);
    setStatus('Transfer resumed.');
    if (resumeResolver) {
      resumeResolver();
      resumeResolver = null;
    }
  } else if (msg.type === 'done') {
    writeQueue = writeQueue.then(async () => {
      if (writableStream) {
        await writableStream.close();
        writableStream = null;
      }
      incomingMeta = null;
      setPauseControls(false, false);
      speedLabel.textContent = 'Done';
      setStatus('File received and saved to disk!');
      receiverBox.classList.add('hidden');
    });
  }
}

// --- 5. Sender Logic ---

fileInput.onchange = () => {
  selectedFile = fileInput.files[0];
  sendBtn.disabled = !selectedFile;
};

sendBtn.onclick = () => {
  if (!selectedFile || dataChannel?.readyState !== 'open') return;
  activeTransferId = `${selectedFile.name}-${selectedFile.size}-${selectedFile.lastModified}`;
  dataChannel.send(JSON.stringify({
    type: 'meta',
    transferId: activeTransferId,
    name: selectedFile.name,
    size: selectedFile.size
  }));
  setStatus('Waiting for peer to accept...');
};

async function streamFileToPeer(startOffset = 0) {
  const myRunId = ++streamRunId;
  let offset = startOffset;

  while (offset < selectedFile.size) {
    if (myRunId !== streamRunId || dataChannel?.readyState !== 'open') return;

    if (isPaused) {
      await new Promise((resolve) => { resumeResolver = resolve; });
      if (myRunId !== streamRunId || dataChannel?.readyState !== 'open') return;
    }

    if (dataChannel.bufferedAmount > MAX_BUFFERED_AMOUNT) {
      await new Promise((resolve) => {
        const onLow = () => { cleanup(); resolve(); };
        const onClose = () => { cleanup(); resolve(); };
        const cleanup = () => {
          dataChannel.removeEventListener('bufferedamountlow', onLow);
          dataChannel.removeEventListener('close', onClose);
        };
        dataChannel.addEventListener('bufferedamountlow', onLow);
        dataChannel.addEventListener('close', onClose);
      });
      if (myRunId !== streamRunId || dataChannel?.readyState !== 'open') return;
    }

    const slice = selectedFile.slice(offset, offset + CHUNK_SIZE);
    const buffer = await slice.arrayBuffer();

    if (myRunId !== streamRunId || dataChannel?.readyState !== 'open') return;

    dataChannel.send(buffer);
    offset += buffer.byteLength;
    updateProgress(offset, selectedFile.size);
  }

  if (myRunId === streamRunId && dataChannel?.readyState === 'open') {
    dataChannel.send(JSON.stringify({ type: 'done' }));
    setPauseControls(false, false);
    speedLabel.textContent = 'Done';
    setStatus('Transfer complete!');
  }
}

// --- 6. Receiver Logic ---

acceptBtn.onclick = async () => {
  try {
    const fileHandle = await window.showSaveFilePicker({
      suggestedName: incomingMeta.name
    });
    writableStream = await fileHandle.createWritable();
    isPaused = false;
    lastSpeedTime = 0;
    setPauseControls(true, false);
    dataChannel.send(JSON.stringify({ type: 'ready' }));
    setStatus('Receiving file directly to disk...');
  } catch (err) {
    setStatus('Save cancelled or browser unsupported (use Chrome/Edge).');
  }
};

function handleFileChunk(arrayBuffer) {
  if (!writableStream) return;

  writeQueue = writeQueue.then(async () => {
    await writableStream.write(arrayBuffer);
    receivedBytes += arrayBuffer.byteLength;
    updateProgress(receivedBytes, incomingMeta.size);
  });
}
