const paths = {
  brand: 'M12 2 22 7 12 12 2 7Z M2 12l10 5 10-5 M2 17l10 5 10-5',
  layers: 'M3 5h18v5H3z M3 14h18v5H3z M7 7.5h2 M7 16.5h2',
  server: 'M5 3h14q2 0 2 2v4q0 2-2 2H5q-2 0-2-2V5q0-2 2-2z M5 13h14q2 0 2 2v4q0 2-2 2H5q-2 0-2-2v-4q0-2 2-2z M7 7h.1 M7 17h.1',
  grid: 'M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z',
  archive: 'M3 4h18v4H3z M5 8v12h14V8 M10 12h4',
  pause: 'M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0 M10 9v6 M14 9v6',
  shield: 'M12 2 4 5v6q0 7 8 11 8-4 8-11V5Z M8.75 11.5l2.25 2.25 4.5-4.5',
  menu: 'M3 6h18 M3 12h18 M3 18h18',
  logout: 'M10 3H5q-2 0-2 2v14q0 2 2 2h5 M10 12h11 M16 7l5 5-5 5',
  eye: 'M2 12Q12-4 22 12 12 28 2 12Z M15 12a3 3 0 1 1-6 0 3 3 0 1 1 6 0',
  eyeOff: 'M3 3l18 18 M9.5 5Q17 4 22 12l-2.5 3 M16 18Q8 22 2 12l3-4',
  refresh: 'M20 5v6h-6 M4 19v-6h6 M20 11a8.1 8.1 0 0 0-14-4 M4 13a8.1 8.1 0 0 0 14 4',
  search: 'M18 10.5a7.5 7.5 0 1 1-15 0 7.5 7.5 0 1 1 15 0 M16 16l5 5',
  moon: 'M20.8 14.5A9 9 0 1 1 9.5 3.2 8.5 8.5 0 0 0 20.8 14.5Z',
  sun: 'M17 12a5 5 0 1 1-10 0 5 5 0 1 1 10 0 M12 2v2 M12 20v2 M2 12h2 M20 12h2 M5 5l1 1 M18 18l1 1 M5 19l1-1 M18 6l1-1',
  time: 'M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0 M12 6v6l4 2',
  activity:'M2 12h5l3-9 4 18 3-9h5',
  left:'M20 12H4 M11 5l-7 7 7 7',
  right:'M4 12h16 M13 5l7 7-7 7',
  next:'M9 6l6 6-6 6',
  cross:'M6 6l12 12 M18 6 6 18',
  check:'M5 12l4 4L19 6',
  copy:'M9 9h12v12H9z M15 5V3H3v12h2',
  trash:'M3 6h18 M5 6l1 15h12l1-15 M9 6V3h6v3 M10 10v7 M14 10v7',
  play:'M6 4l13 8L6 20z',
  replay:'M3 4v6h6 M3 10a9 9 0 1 1 2 8',
  send:'M21 3 3 10l8 3 3 8z M11 13 21 3',
  alert:'M12 3 2 20h20Z M12 9v4 M12 16v.2',
  filter:'M3 6h9 M16 6h5 M3 18h5 M12 18h9 M12 4h4v4h-4z M8 16h4v4H8z'
};

export function icon(name) {
  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg');
  svg.setAttribute('viewBox', '0 0 24 24');
  svg.setAttribute('aria-hidden', 'true');
  const path = document.createElementNS(ns, 'path');
  path.setAttribute('d', paths[name]);
  svg.append(path);
  return svg;
}
