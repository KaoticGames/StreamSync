// Font helpers for the OBS events overlay.
// The overlay CSP only allows style-src/font-src 'self', so Google fonts must
// come through the local /google-fonts.css proxy (which rewrites gstatic file
// URLs to /google-fonts/file). Every family stack ends in sans-serif so a
// font that fails to load never falls back to the browser's default serif.
(function (root) {
  const FALLBACK_STACK = 'system-ui, -apple-system, "Segoe UI", sans-serif';

  /** Same-origin stylesheet href for a Google font family ("" if none). */
  function googleFontCssHref(family) {
    const fam = String(family || "").trim();
    if (!fam) return "";
    return "/google-fonts.css?family=" + encodeURIComponent(fam);
  }

  /** CSS font-family value: quoted family followed by a generic fallback. */
  function fontFamilyStack(family) {
    const fam = String(family || "").trim();
    if (!fam) return FALLBACK_STACK;
    // Already a CSS stack (legacy configs store "Montserrat, system-ui, ..."):
    // keep it as-is rather than quoting the whole list as one family name.
    if (fam.includes(",")) return fam + ", " + FALLBACK_STACK;
    return JSON.stringify(fam) + ", " + FALLBACK_STACK;
  }

  root.StreamSyncOverlayFonts = {
    googleFontCssHref,
    fontFamilyStack,
    FALLBACK_STACK,
  };
})(typeof window !== "undefined" ? window : globalThis);
