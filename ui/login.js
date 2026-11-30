const form = document.querySelector('#login-form');
const button = form.querySelector('button');
const error = document.querySelector('#login-error');

form.addEventListener('submit', async (event) => {
  event.preventDefault();
  if (button.disabled) return;
  const { username, password } = Object.fromEntries(new FormData(form));
  button.disabled = true;
  error.textContent = '';
  try {
    const reply = await fetch(form.action, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-NT-Request': '1' },
      body: JSON.stringify({ username, password }),
    });
    if (reply.status === 204) {
      window.location.replace('/');
      return;
    }
    if (reply.status === 401) error.textContent = 'Invalid username or password.';
    else if (reply.status === 403) error.textContent = 'Login blocked. Try again in a minute.';
    else error.textContent = 'Could not log in. Try again.';
  } catch {
    error.textContent = 'Could not reach nerTorrent. Try again.';
  } finally {
    button.disabled = false;
  }
});

button.disabled = false;
