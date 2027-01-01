// Colors programs and logs, for the editors of the tutorial and the playground.
const esc = s => String(s).replace(/[&<>"']/g, c => `&#${c.charCodeAt(0)};`);

// The words of a program. An editor shows the groups as: a comment; text, and the names by which the
// outside knows an input or an output; a word of the language; and a step, the word after a |.
const CODE = /(--.*)|("[^"]*"|(?<=(?:^|[;{}])\s*(?:feed|input|output)\s+)\p{XID_Continue}+)|(?<!\p{XID_Continue})(let|feed|input|output|var|set|loop|region|func|call|enum|type|struct|in|match|inject)(?!\p{XID_Continue})|(?<=\|\s*)([a-z_]\w*)(?!\p{XID_Continue})/gu;
function color(text, words, mark) { // `mark` gives the class of a line, by its number from 1
  return text.split('\n').map((line, i) => {
    let html = '', at = 0;
    for (const m of line.matchAll(words)) { html += esc(line.slice(at, m.index)) + (m[1] ? `<i>${esc(m[1])}</i>` : m[2] ? `<u>${esc(m[2])}</u>` : m[3] ? `<b>${esc(m[3])}</b>` : `<em>${esc(m[4])}</em>`); at = m.index + m[0].length; }
    html += esc(line.slice(at));
    const when = mark(i + 1);
    return when ? `<span class="${when}">${html || ' '}</span>` : html;
  }).join('\n') + '\n';
}
