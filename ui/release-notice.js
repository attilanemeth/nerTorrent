/** Renders release updates and remembers dismissal for the current page. */
export function createReleaseNotice(notice) {
  const message = notice.querySelector('[role="status"]');
  const link = notice.querySelector('a');
  const dismiss = notice.querySelector('button');
  let version;
  let dismissedVersion;

  dismiss.addEventListener('click', () => {
    dismissedVersion = version;
    notice.hidden = true;
  });

  return (update) => {
    let url;
    if (typeof update?.version === 'string' && update.version && typeof update.url === 'string') {
      try { url = new URL(update.url); } catch { /* invalid release link */ }
    }
    if (url?.origin !== 'https://github.com' || update.version === dismissedVersion) {
      notice.hidden = true;
      return;
    }
    version = update.version;
    link.href = url.href;
    notice.hidden = false;
    const text = `nerTorrent v${version} is available`;
    if (message.textContent !== text) message.textContent = text;
  };
}
