import eslint from '@eslint/js'
import prettier from 'eslint-config-prettier'
import { defineConfig } from 'eslint/config'
import { importX } from 'eslint-plugin-import-x'
import typescript from 'typescript-eslint'

/**
 * ESLint configuration
 */
export default defineConfig(
  {
    /**
     * Ignored paths
     */
    ignores: ['node_modules', 'dist', 'src/threads/bundle'],
  },
  eslint.configs.recommended,
  typescript.configs.strictTypeChecked,
  typescript.configs.stylisticTypeChecked,
  {
    /**
     * Import rules
     */
    plugins: {
      /**
       * Duplicate import checks
       */
      'import-x': importX,
    },
    /**
     * Parser options
     */
    languageOptions: {
      /**
       * Type information
       */
      parserOptions: {
        /**
         * Project service
         */
        projectService: true,
        /**
         * Root directory
         */
        tsconfigRootDir: import.meta.dirname,
      },
    },
    /**
     * Project rules
     */
    rules: {
      /**
       * Explicit return types
       */
      '@typescript-eslint/explicit-function-return-type': 'error',
      /**
       * Explicit access modifiers
       */
      '@typescript-eslint/explicit-member-accessibility': [
        'error',
        { accessibility: 'explicit' },
      ],
      /**
       * Type only imports
       */
      '@typescript-eslint/consistent-type-imports': [
        'error',
        { prefer: 'type-imports', fixStyle: 'inline-type-imports' },
      ],
      /**
       * Type aliases, never interfaces
       */
      '@typescript-eslint/consistent-type-definitions': ['error', 'type'],
      /**
       * One import per module, with types inline next to values
       */
      'import-x/no-duplicates': ['error', { 'prefer-inline': true }],
      /**
       * No parameter properties
       */
      '@typescript-eslint/parameter-properties': 'error',
      /**
       * Generics are passed at every call site, even when used once
       */
      '@typescript-eslint/no-unnecessary-type-parameters': 'off',
      /**
       * Generics stay explicit even when they match the default
       */
      '@typescript-eslint/no-unnecessary-type-arguments': 'off',
    },
  },
  prettier,
)
