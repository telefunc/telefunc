export { MAX_SIGNALS }
export { vertexShader }
export { fragmentShader }

const MAX_SIGNALS = 16

// Every 6 vertices are the two triangles of one chevron. The chevrons stay in place, only the light on them moves.
// All lengths are in CSS pixels, with y pointing down.
const vertexShader = `#version 300 es
uniform vec2 uSize;
uniform float uIntro;                      // 0 when the page opens, 1 when the first wave has passed
uniform vec3 uPointer;                    // x, y, strength
uniform vec4 uPaths[${MAX_SIGNALS}];      // from, to
uniform float uProgress[${MAX_SIGNALS}];  // 0 to 1, or below 0 when unused
uniform float uReach[${MAX_SIGNALS}];     // how far the light reaches to each side of the path
uniform vec4 uInk;
uniform vec4 uLight;
uniform vec2 uOrigin;                     // the center of the first chevron
uniform float uCell;
uniform int uColumns;
const vec2 corners[6] = vec2[](vec2(-1, -1), vec2(1, -1), vec2(-1, 1), vec2(-1, 1), vec2(1, -1), vec2(1, 1));
const vec2 chevron = vec2(2.9, 5.3);
out vec2 vLocal;
flat out vec4 vColor;

// The logo's mark, three chevrons that get stronger, repeated across the whole stage.
float getMark(vec2 p) {
  float period = max(uSize.x * 0.95, 760.0);
  float x = p.x + abs(p.y - uSize.y * 0.56) * 0.62;
  float u = fract(x / period + 0.12) * 4.0;
  float band = smoothstep(0.0, 0.2, fract(u)) * (1.0 - smoothstep(0.45, 0.65, fract(u)));
  float strength = max(0.0, 1.0 - floor(3.0 - floor(u)) * 0.34) * step(floor(u), 2.5);
  return band * strength;
}

float getRipple(vec2 q, float progress) {
  float distance = (length(q) - progress * 320.0) / 40.0;
  return 0.5 * exp(-distance * distance) * max(0.0, 1.0 - progress);
}

// An arrowhead of light: sharp in front, and longer behind. With it, how much it turns the chevron.
vec2 getPulse(vec2 q, vec2 path, float reach, float progress) {
  float len = length(path);
  vec2 along = path / len;
  float s = dot(q, along);
  float side = abs(dot(q, vec2(-along.y, along.x)));
  float behind = progress * (len + 0.6 * reach + 340.0) - s - 0.6 * side;
  float wave = smoothstep(0.0, 34.0, behind) * exp(-max(behind - 34.0, 0.0) / 84.0);
  float inside = smoothstep(-30.0, 0.0, s) * (1.0 - smoothstep(len, len + 30.0, s));
  float area = (1.0 - smoothstep(0.35 * reach, reach, side)) * inside;
  // The chevron turns before the light comes, and slowly turns back after it
  float turn = smoothstep(-150.0, 30.0, behind) * (1.0 - smoothstep(130.0, 420.0, behind));
  return vec2(wave, turn * smoothstep(0.0, 0.16, progress)) * area;
}

// From 0 to 1 as one direction becomes stronger than the opposite one
float getLead(float own, float opposite) {
  return smoothstep(0.1, 0.9, own / (own + opposite + 0.1));
}

void main() {
  int index = gl_VertexID / 6;
  vec2 center = uOrigin + vec2(index % uColumns, index / uColumns) * uCell;

  vec2 fromPointer = (center - uPointer.xy) / 110.0;
  float light = 0.3 * exp(-dot(fromPointer, fromPointer)) * uPointer.z;
  float strength = uLight.a;
  vec4 turns = vec4(0.0); // right, left, down, up
  for (int i = 0; i < ${MAX_SIGNALS}; i++) {
    if (uProgress[i] < 0.0) continue;
    vec2 q = center - uPaths[i].xy;
    vec2 path = uPaths[i].zw - uPaths[i].xy;
    if (length(path) < 1.0) {
      light = max(light, getRipple(q, uProgress[i]));
      continue;
    }
    vec2 pulse = getPulse(q, path, uReach[i], uProgress[i]);
    bool isLevel = abs(path.x) > abs(path.y);
    vec4 direction = vec4(
      isLevel && path.x > 0.0, isLevel && path.x < 0.0,
      !isLevel && path.y > 0.0, !isLevel && path.y < 0.0
    );
    turns = max(turns, direction * pulse.y);
    if (pulse.x <= light) continue;
    light = pulse.x;
    strength = mix(uLight.a, 1.0, smoothstep(50.0, 120.0, uReach[i]));
  }

  // Between two opposite ways they flip, so they never point aside
  float angle = 1.5708 * getLead(max(turns.z, turns.w), max(turns.x, turns.y));
  float flip = 1.0 - 2.0 * getLead(max(turns.y, turns.w), max(turns.x, turns.z));
  vec2 turn = vec2(cos(angle), sin(angle));

  // The first wave of light spreads from under the headline, and leaves the chevrons behind it
  float fromMiddle = length((center - uSize * vec2(0.5, 0.42)) * vec2(1.0, 1.25));
  float passed = uIntro * (length(uSize) * 0.75 + 420.0) - fromMiddle;
  float isThere = smoothstep(0.0, 90.0, passed);
  float first = isThere * exp(-max(passed - 60.0, 0.0) / 120.0) * (1.0 - smoothstep(0.8, 1.0, uIntro));

  float mark = getMark(center);
  float ink = uInk.a * (0.2 + 1.3 * mark);
  light = max(light, 0.75 * first);
  float alpha = mix(ink, strength, light) * isThere * smoothstep(0.0, 0.7, abs(flip));
  vColor = vec4(mix(uInk.rgb, uLight.rgb, smoothstep(0.0, 0.4, light)) * alpha, alpha);
  vLocal = corners[gl_VertexID % 6] * (chevron + 2.0);
  // The chevrons of the mark are larger, so it lies in front of the others
  float scale = 0.84 + 0.36 * mark + 0.7 * light * smoothstep(uLight.a, 1.0, strength);
  vec2 flipped = vec2(vLocal.x * flip, vLocal.y);
  vec2 turned = vec2(flipped.x * turn.x - flipped.y * turn.y, flipped.x * turn.y + flipped.y * turn.x);
  gl_Position = vec4((center + turned * scale) / uSize * vec2(2.0, -2.0) + vec2(-1.0, 1.0), 0.0, 1.0);
}`

const fragmentShader = `#version 300 es
precision highp float;

const vec2 chevron = vec2(2.9, 5.3);
uniform float uPixel; // the size of a pixel of the screen
in vec2 vLocal;
flat in vec4 vColor;
out vec4 color;

float toSegment(vec2 p, vec2 a, vec2 b) {
  vec2 ab = b - a;
  return length(p - a - ab * clamp(dot(p - a, ab) / dot(ab, ab), 0.0, 1.0));
}

void main() {
  vec2 p = vec2(vLocal.x, abs(vLocal.y));
  float d = toSegment(p, vec2(chevron.x, 0.0), vec2(-chevron.x, chevron.y)) - 1.05;
  color = vColor * (1.0 - smoothstep(-0.5 * uPixel, 0.5 * uPixel, d));
}`
