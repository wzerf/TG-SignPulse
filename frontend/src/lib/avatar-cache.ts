/**
 * 账号头像 ObjectURL 缓存：每个账号在同一会话内仅保留一个活动 blob 引用，
 * 替换或整体释放时回收旧 URL，避免账号列表反复刷新时泄漏 blob 内存。
 */
export class AvatarUrlCache {
  private urls = new Map<string, string>()
  private unavailableUntil = new Map<string, number>()
  private pending = new Map<string, Promise<string | undefined>>()

  /** 返回已缓存的 ObjectURL；未加载过则返回 undefined */
  get(name: string): string | undefined {
    return this.urls.get(name)
  }

  /** 登记新 URL；若该账号已有旧 URL 且不同，先回收旧引用 */
  set(name: string, url: string): void {
    const prev = this.urls.get(name)
    if (prev && prev !== url) {
      revoke(prev)
    }
    this.urls.set(name, url)
    this.unavailableUntil.delete(name)
  }

  /** 复用进行中的请求；没有图片时短暂保留占位，避免每次刷新都下载。 */
  async load(name: string, fetchAvatar: () => Promise<Blob>): Promise<string | undefined> {
    const cached = this.get(name)
    if (cached) return cached
    if ((this.unavailableUntil.get(name) ?? 0) > Date.now()) return undefined
    const pending = this.pending.get(name)
    if (pending) return pending

    const request = Promise.resolve().then(fetchAvatar).then((blob) => {
      // 页面已卸载或请求已失效，不再创建 ObjectURL。
      if (this.pending.get(name) !== request) return undefined
      if (!blob.size) {
        this.unavailableUntil.set(name, Date.now() + 60_000)
        return undefined
      }
      const url = URL.createObjectURL(blob)
      this.set(name, url)
      return url
    }).finally(() => {
      if (this.pending.get(name) === request) this.pending.delete(name)
    })
    this.pending.set(name, request)
    return request
  }

  /** 组件卸载时统一回收全部 ObjectURL */
  release(): void {
    for (const url of this.urls.values()) {
      revoke(url)
    }
    this.urls.clear()
    this.unavailableUntil.clear()
    this.pending.clear()
  }
}

function revoke(url: string): void {
  try {
    URL.revokeObjectURL(url)
  } catch {
    /* ignore */
  }
}
