export interface LayoutInput {
  id: number;
  value: number;
}

export interface LayoutRect<T extends LayoutInput> {
  item: T;
  x: number;
  y: number;
  w: number;
  h: number;
}

function worstAspectRatio(row: number[], shortSide: number): number {
  if (row.length === 0 || shortSide <= 0) return Infinity;
  let sum = 0;
  let min = Infinity;
  let max = -Infinity;
  for (const v of row) {
    sum += v;
    if (v < min) min = v;
    if (v > max) max = v;
  }
  if (sum <= 0 || min <= 0) return Infinity;
  const s2 = sum * sum;
  const w2 = shortSide * shortSide;
  return Math.max((w2 * max) / s2, s2 / (w2 * min));
}

/**
 * Bruls-Huizing-van Wijk squarified treemap layout.
 * Runs in O(N) time and produces low-aspect-ratio rectangles ideal for Canvas 2D rendering.
 */
export function squarify<T extends LayoutInput>(
  items: T[],
  x: number,
  y: number,
  width: number,
  height: number
): LayoutRect<T>[] {
  const valid = items
    .filter((it) => it.value > 0)
    .sort((a, b) => b.value - a.value);
  if (valid.length === 0 || width <= 0 || height <= 0) return [];

  const totalValue = valid.reduce((acc, it) => acc + it.value, 0);
  const totalArea = width * height;
  const scale = totalArea / totalValue;

  const rects: LayoutRect<T>[] = [];
  let rx = x;
  let ry = y;
  let rw = width;
  let rh = height;
  let i = 0;

  while (i < valid.length && rw > 0.5 && rh > 0.5) {
    const horizontal = rw >= rh;
    const shortSide = horizontal ? rh : rw;

    const rowItems: T[] = [];
    const rowAreas: number[] = [];
    let bestWorst = Infinity;

    while (i < valid.length) {
      const area = valid[i].value * scale;
      const nextAreas = [...rowAreas, area];
      const nextWorst = worstAspectRatio(nextAreas, shortSide);
      if (rowItems.length === 0 || nextWorst <= bestWorst) {
        rowItems.push(valid[i]);
        rowAreas.push(area);
        bestWorst = nextWorst;
        i++;
      } else {
        break;
      }
    }

    const rowSum = rowAreas.reduce((a, b) => a + b, 0);
    const thickness = rowSum / shortSide;
    if (thickness <= 0 || !Number.isFinite(thickness)) break;

    let offset = 0;
    for (let j = 0; j < rowItems.length; j++) {
      const span = rowAreas[j] / thickness;
      if (horizontal) {
        rects.push({
          item: rowItems[j],
          x: rx,
          y: ry + offset,
          w: thickness,
          h: span,
        });
      } else {
        rects.push({
          item: rowItems[j],
          x: rx + offset,
          y: ry,
          w: span,
          h: thickness,
        });
      }
      offset += span;
    }

    if (horizontal) {
      rx += thickness;
      rw -= thickness;
    } else {
      ry += thickness;
      rh -= thickness;
    }
  }

  return rects;
}

export function formatBytes(bytes: number, signed = false): string {
  const sign = bytes < 0 ? "-" : signed && bytes > 0 ? "+" : "";
  const abs = Math.abs(bytes);
  if (abs < 1024) return `${sign}${abs} B`;
  const units = ["KiB", "MiB", "GiB", "TiB"];
  let val = abs / 1024;
  let u = 0;
  while (val >= 1024 && u < units.length - 1) {
    val /= 1024;
    u++;
  }
  return `${sign}${val.toFixed(val >= 100 ? 0 : val >= 10 ? 1 : 2)} ${units[u]}`;
}
