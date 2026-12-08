/**
 * AvatarUrlCache：ObjectURL 复用与回收行为。
 */
import { describe, expect, it, vi, afterEach } from 'vitest'
import { AvatarUrlCache } from '../lib/avatar-cache'

describe('AvatarUrlCache', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('复用已缓存 URL，替换时回收旧引用', () => {
    const revoke = vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => {})
    const cache = new AvatarUrlCache()

    expect(cache.get('acc-1')).toBeUndefined()
    cache.set('acc-1', 'blob:a')
    expect(cache.get('acc-1')).toBe('blob:a')

    // 同账号新 URL：旧 blob 被回收
    cache.set('acc-1', 'blob:b')
    expect(revoke).toHaveBeenCalledWith('blob:a')
    expect(cache.get('acc-1')).toBe('blob:b')

    // 相同 URL 重复登记不重复回收
    cache.set('acc-1', 'blob:b')
    expect(revoke).toHaveBeenCalledTimes(1)
  })

  it('release 回收全部 URL 并清空缓存', () => {
    const revoke = vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => {})
    const cache = new AvatarUrlCache()
    cache.set('acc-1', 'blob:a')
    cache.set('acc-2', 'blob:b')

    cache.release()
    expect(revoke).toHaveBeenCalledWith('blob:a')
    expect(revoke).toHaveBeenCalledWith('blob:b')
    expect(cache.get('acc-1')).toBeUndefined()
    expect(cache.get('acc-2')).toBeUndefined()
  })

  it('release 后再次使用可重新登记', () => {
    vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => {})
    const cache = new AvatarUrlCache()
    cache.set('acc-1', 'blob:a')
    cache.release()
    cache.set('acc-1', 'blob:c')
    expect(cache.get('acc-1')).toBe('blob:c')
  })

  it('空头像不创建 blob URL，短暂缓存空结果后允许重新下载', async () => {
    const now = vi.spyOn(Date, 'now').mockReturnValue(1000)
    const create = vi.spyOn(URL, 'createObjectURL').mockReturnValue('blob:new')
    const fetchAvatar = vi.fn().mockResolvedValueOnce(new Blob()).mockResolvedValueOnce(new Blob(['photo']))
    const cache = new AvatarUrlCache()

    expect(await cache.load('acc-1', fetchAvatar)).toBeUndefined()
    expect(await cache.load('acc-1', fetchAvatar)).toBeUndefined()
    expect(fetchAvatar).toHaveBeenCalledTimes(1)
    expect(create).not.toHaveBeenCalled()

    now.mockReturnValue(61_000)
    expect(await cache.load('acc-1', fetchAvatar)).toBe('blob:new')
    expect(fetchAvatar).toHaveBeenCalledTimes(2)
  })

  it('同账号并发刷新共享请求和 URL', async () => {
    const create = vi.spyOn(URL, 'createObjectURL').mockReturnValue('blob:shared')
    const fetchAvatar = vi.fn().mockResolvedValue(new Blob(['photo']))
    const cache = new AvatarUrlCache()

    expect(await Promise.all([cache.load('acc-1', fetchAvatar), cache.load('acc-1', fetchAvatar)]))
      .toEqual(['blob:shared', 'blob:shared'])
    expect(fetchAvatar).toHaveBeenCalledTimes(1)
    expect(create).toHaveBeenCalledTimes(1)
  })

  it('释放缓存后未完成的请求不创建 URL', async () => {
    const create = vi.spyOn(URL, 'createObjectURL').mockReturnValue('blob:late')
    const cache = new AvatarUrlCache()
    const pending = cache.load('acc-1', async () => new Blob(['photo']))
    cache.release()

    expect(await pending).toBeUndefined()
    expect(create).not.toHaveBeenCalled()
  })
})
