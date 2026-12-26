export { MAX_SIGNALS }
export { vertexShader }
export { fragmentShader }

const MAX_SIGNALS = 6

// Every 6 vertices are the two triangles of one chevron. All lengths are in CSS pixels, with y pointing down.
const vertexShader = `#version 300 es
uniform vec2 uSize;
uniform float uTime;
uniform float uScroll;
uniform vec3 uPointer;                    // x, y, strength
uniform vec4 uPaths[${MAX_SIGNALS}];      // from, to
uniform float uProgress[${MAX_SIGNALS}];  // 0 to 1, or below 0 when unused
uniform vec3 uInk;
uniform vec3 uLight;
uniform float uInkAlpha;
uniform float uCell;
uniform float uParallax;
uniform float uStrength;
uniform int uColumns;
const vec2 corners[6] = vec2[](vec2(-1, -1), vec2(1, -1), vec2(-1, 1), vec2(-1, 1), vec2(1, -1), vec2(1, 1));
out vec2 vLocal;
flat out float vLength;
flat out float vThickness;
flat out vec4 vColor;

float hash(vec2 p) {
  return fract(sin(dot(p, vec2(127.1, 311.7))) * 43758.5453);
}

// The logo's mark, three chevrons that get stronger, repeated across the whole window
float mark(vec2 p) {
  float period = max(uSize.x * 0.95, 760.0);
  float x = p.x + abs(p.y - uSize.y * 0.56) * 0.62;
  float u = fract((x - uTime * 9.0 - uScroll * 0.35) / period) * 4.0;
  float band = smoothstep(0.0, 0.05, fract(u)) * (1.0 - smoothstep(0.56, 0.61, fract(u)));
  float strength = max(0.0, 1.0 - floor(3.0 - floor(u)) * 0.34) * step(floor(u), 2.5);
  return band * strength;
}

void addPointer(vec2 center, inout float light, inout vec2 direction) {
  vec2 q = center - uPointer.xy;
  float near = exp(-dot(q, q) / 16000.0) * uPointer.z;
  light += near * 0.55;
  direction += normalize(q + 0.001) * near * 1.6;
}

void addRipple(vec2 q, float progress, inout float light, inout vec2 direction) {
  float distance = (length(q) - progress * 420.0) / 34.0;
  float ring = exp(-distance * distance) * max(0.0, 1.0 - progress);
  light += ring;
  direction += normalize(q + 0.001) * ring * 5.0;
}

void addPulse(vec2 q, vec2 path, float progress, inout float light, inout vec2 direction) {
  float len = length(path);
  vec2 along = path / len;
  float s = dot(q, along);
  float side = dot(q, vec2(-along.y, along.x));
  float behind = progress * (len + 200.0) - 60.0 - s;
  float pulse = exp(-max(behind, 0.0) / 120.0) * smoothstep(-26.0, 0.0, behind);
  // Wide where it leaves and arrives, narrow in between
  float middle = clamp(s / len, 0.0, 1.0) * 2.0 - 1.0;
  float width = 62.0 + 90.0 * middle * middle;
  float inside = smoothstep(-70.0, -20.0, s) * (1.0 - smoothstep(len + 20.0, len + 70.0, s));
  float lit = pulse * exp(-side * side / (width * width)) * inside;
  light += lit * 2.4;
  direction += along * lit * 5.0;
}

void main() {
  float offset = uScroll * uParallax;
  int chevron = gl_VertexID / 6;
  vec2 id = vec2(chevron % uColumns, chevron / uColumns);
  id.y += floor(offset / uCell);
  vec2 center = (id + 0.5) * uCell - vec2(0.0, offset);

  float light = 0.0;
  vec2 direction = vec2(1.0, 0.0);
  addPointer(center, light, direction);
  for (int i = 0; i < ${MAX_SIGNALS}; i++) {
    if (uProgress[i] < 0.0) continue;
    vec2 q = center - uPaths[i].xy;
    vec2 path = uPaths[i].zw - uPaths[i].xy;
    if (length(path) < 1.0) addRipple(q, uProgress[i], light, direction);
    else addPulse(q, path, uProgress[i], light, direction);
  }
  light = clamp(light, 0.0, 1.0);
  direction = normalize(direction);

  float ink = 0.14 + 2.5 * mark(center);
  ink *= 0.75 + 0.25 * sin(uTime * 0.7 + hash(id) * 6.2832);
  float alpha = mix(min(ink * uInkAlpha, 1.0), 1.0, light) * uStrength;
  vColor = vec4(mix(uInk, uLight, smoothstep(0.0, 0.35, light)) * alpha, alpha);
  vLength = uCell * (0.15 + 0.15 * light);
  vThickness = uCell * (0.035 + 0.065 * light);

  vLocal = corners[gl_VertexID % 6] * (vec2(0.55, 1.0) * vLength + vThickness + 1.0);
  vec2 point = center + direction * vLocal.x + vec2(-direction.y, direction.x) * vLocal.y;
  gl_Position = vec4(point / uSize * vec2(2.0, -2.0) + vec2(-1.0, 1.0), 0.0, 1.0);
}`

const fragmentShader = `#version 300 es
precision highp float;

in vec2 vLocal;
flat in float vLength;
flat in float vThickness;
flat in vec4 vColor;
out vec4 color;

float toSegment(vec2 p, vec2 a, vec2 b) {
  vec2 ab = b - a;
  return length(p - a - ab * clamp(dot(p - a, ab) / dot(ab, ab), 0.0, 1.0));
}

void main() {
  vec2 p = vec2(vLocal.x, abs(vLocal.y));
  float d = toSegment(p, vec2(vLength * 0.55, 0.0), vec2(-vLength * 0.55, vLength));
  color = vColor * (1.0 - smoothstep(vThickness - 0.35, vThickness + 0.65, d));
}`
