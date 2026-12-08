// Copy buttons for the command blocks. Without clipboard access the buttons stay hidden.
for (const button of document.querySelectorAll('.copy')) {
  if (!navigator.clipboard) { button.hidden = true; continue; }
  const label = button.textContent;
  button.addEventListener('click', async () => {
    const code = button.parentElement.querySelector('code');
    try {
      await navigator.clipboard.writeText(code.textContent);
      button.textContent = 'Copied';
    } catch {
      button.textContent = 'Copy failed';
    }
    setTimeout(() => { button.textContent = label; }, 1600);
  });
}
