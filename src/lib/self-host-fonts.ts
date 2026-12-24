// The Lancashire Budget Challenge and Lancashire Voice pages are generated in Reports, and
// their templates link Google Fonts. The privacy and cookies pages say no font request goes
// to a third party, so the links are taken out here and each wrapper imports the same faces
// from @fontsource. IBM Plex Mono is not installed: Source Code Pro, the site's record face,
// takes its place (both are 0.6em wide, so columns of figures keep their width).
// scripts/guard-outside-fonts.mjs fails the build if an outside font comes back.
export const selfHostFonts = (html: string): string =>
  html
    .replace(/<link\b[^>]*\bfonts\.(?:googleapis|gstatic)\.com[^>]*>\s*/g, '')
    .replaceAll('"IBM Plex Mono"', '"Source Code Pro"');
