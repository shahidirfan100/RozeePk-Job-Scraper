import apifyEslintConfig from '@apify/eslint-config';

// eslint-disable-next-line import/no-default-export
export default [
    // storage/ is run output and gitignored, so it is not linted.
    { ignores: ['storage/**'] },
    ...apifyEslintConfig,
    // Windows checkouts use CRLF; git stores LF, so the rule only fires locally.
    { rules: { 'linebreak-style': 'off' } },
];
