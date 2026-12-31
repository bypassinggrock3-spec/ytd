// Configure this to your Render service URL after deployment.
const SIGNALING_URL = "https://pawsocks-stream.onrender.com";
const ROOM = "main";
const video = document.getElementById("video");
const state = document.getElementById("state");
const message = document.getElementById("message");
const button = document.getElementById("connect");

let socket = null;
let pc = null;
let peerId = null;
let reconnectTimer = null;

function setState(text, detail) {
  state.textContent = text;
  message.textContent = detail || "";
}
function waitForIceGathering(connection) {
  if (connection.iceGatheringState === "complete") return Promise.resolve();
  return new Promise(resolve => {
    const check = () => {
      if (connection.iceGatheringState === "complete") {
        connection.removeEventListener("icegatheringstatechange", check);
        resolve();
      }
    };
    connection.addEventListener("icegatheringstatechange", check);
    setTimeout(resolve, 10000);
  });
}
function send(data) {
  if (socket && socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify(data));
}
function closePeer() {
  if (pc) { pc.close(); pc = null; }
  video.srcObject = null;
}
async function handleOffer(data) {
  closePeer();
  pc = new RTCPeerConnection({
    iceServers: [{urls:"stun:stun.l.google.com:19302"}]
  });
  pc.ontrack = event => {
    video.srcObject = event.streams[0];
    video.play().catch(() => {});
    setState("LIVE", "Connected to the live desktop.");
  };
  pc.onconnectionstatechange = () => {
    if (!pc) return;
    if (pc.connectionState === "failed" || pc.connectionState === "disconnected") {
      setState("RECONNECTING", "The video connection was interrupted.");
    }
  };
  await pc.setRemoteDescription({type:"offer", sdp:data.sdp});
  const answer = await pc.createAnswer();
  await pc.setLocalDescription(answer);
  await waitForIceGathering(pc);
  send({type:"answer", target:data.from, sdp:pc.localDescription.sdp});
}
button.addEventListener("click", async () => {
  if (socket && socket.readyState === WebSocket.OPEN) {
    socket.close();
    closePeer();
    button.textContent = "CONNECT";
    setState("OFFLINE", "Disconnected.");
    return;
  }
  const token = window.prompt("Enter the private viewer key:");
  if (!token) return;
  button.disabled = true;
  setState("CONNECTING", "Waking the streaming backend if necessary...");
  socket = new WebSocket(`${SIGNALING_URL.replace(/^http/,"ws")}/ws/${ROOM}?role=viewer&token=${encodeURIComponent(token)}`);
  socket.onopen = () => {
    button.disabled = false;
    button.textContent = "DISCONNECT";
    send({type:"join"});
    setState("WAITING", "Connected. Waiting for the broadcaster...");
  };
  socket.onmessage = async event => {
    const data = JSON.parse(event.data);
    if (data.type === "connected") peerId = data.peer_id;
    if (data.type === "offer") {
      try { await handleOffer(data); }
      catch (err) { console.error(err); setState("ERROR", "Could not establish video. Check the broadcaster and network."); }
    }
    if (data.type === "peer_left") {
      closePeer();
      setState("WAITING", "Broadcaster disconnected.");
    }
    if (data.type === "pong") return;
  };
  socket.onerror = () => setState("ERROR", "Could not reach the streaming backend.");
  socket.onclose = () => {
    button.disabled = false;
    button.textContent = "CONNECT";
    closePeer();
    if (state.textContent !== "ERROR") setState("OFFLINE", "Disconnected from the backend.");
  };
});
