/* In-page replacements for the browser's alert, confirm and prompt, plus HTML escaping. */
(() => {
  const node = (tag, className, text) => {
    const element = document.createElement(tag);
    if (className) element.className = className;
    if (text) element.textContent = text;
    return element;
  };

  // Resolves with null when the person cancels, true when they accept, or the typed or chosen text.
  const ask = ({ title, text, action = 'OK', danger = false, value, options, cancel = true }) => new Promise(resolve => {
    const dialog = node('dialog', 'ui-dialog');
    const form = node('form');
    const heading = node('h2', '', title);
    heading.id = 'uiDialogTitle';
    dialog.setAttribute('aria-labelledby', heading.id);
    form.append(heading);
    if (text) form.append(node('p', '', text));
    let input;
    if (value !== undefined || options) {
      input = node(options ? 'select' : 'input');
      if (options) options.forEach(name => input.append(new Option(name, name)));
      else input.value = value;
      input.required = true;
      input.setAttribute('aria-labelledby', heading.id);
      form.append(input);
    }
    const buttons = node('div', 'ui-dialog__actions');
    if (cancel) {
      const back = node('button', 'secondary', 'Cancel');
      back.type = 'button';
      back.addEventListener('click', () => dialog.close());
      buttons.append(back);
    }
    const accept = node('button', danger ? 'danger' : 'primary', action);
    accept.type = 'submit';
    buttons.append(accept);
    form.append(buttons);
    dialog.append(form);
    let result = null;
    form.addEventListener('submit', event => {
      event.preventDefault();
      result = input ? input.value.trim() : true;
      if (result) dialog.close();
    });
    dialog.addEventListener('click', event => { if (event.target === dialog) dialog.close(); });
    dialog.addEventListener('close', () => { dialog.remove(); resolve(result); });
    document.body.append(dialog);
    dialog.showModal();
    if (input) options ? input.focus() : input.select();
  });

  const escapes = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };
  window.ui = {
    ask,
    fail: (title, error) => ask({ title, text: String(error?.message || error || 'Check your connection and try again.'), cancel: false }),
    escape: value => String(value ?? '').replace(/[&<>"']/g, char => escapes[char])
  };
})();
