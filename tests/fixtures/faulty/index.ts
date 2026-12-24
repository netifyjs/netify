import '../../../src/threads/script/index.ts'

setTimeout((): void => {
  void Promise.reject(new Error('Rejected'))
  throw new Error('Thrown')
}, 300)
