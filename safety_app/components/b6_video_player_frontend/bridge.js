// A3 bridge only: B6.1 vendor module remains unchanged.
import { OverlayPlayer } from './b6_overlay_player.js';
const send = (type, fields = {}) => window.parent.postMessage({isStreamlitMessage:true, type, ...fields}, '*');
const root = document.getElementById('a3-b6-player');
const player = new OverlayPlayer({containerId:'a3-b6-player', autoPlay:false});
let lastUrl = null;
let lastHeight = null;
function updateHeight() {
  // Measure the intrinsic player, never document/viewport height (feedback loop).
  const height = Math.max(100, Math.min(650, Math.ceil(root.getBoundingClientRect().height)));
  if (height === lastHeight) return;
  lastHeight = height;
  send('streamlit:setFrameHeight', {height});
}
const heightObserver = new ResizeObserver(updateHeight);
heightObserver.observe(root);
window.addEventListener('message', event => {
  if (event.source !== window.parent || event.data?.type !== 'streamlit:render') return;
  const args = event.data.args || {};
  if (typeof args.video_url === 'string' && args.video_url !== lastUrl) {
    lastUrl = args.video_url;
    player.loadVideo(lastUrl);
  }
  if (Array.isArray(args.timeline)) player.loadMetadataTimeline(args.timeline);
  requestAnimationFrame(updateHeight);
});
send('streamlit:componentReady', {apiVersion:1});
requestAnimationFrame(updateHeight);
