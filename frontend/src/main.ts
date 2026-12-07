import { createApp } from 'vue'
import { createPinia } from 'pinia'
import './style.css'
import App from './App.vue'
import router from './router'
import i18n from './i18n'

// Activate the updated worker and reload the app once its new shell is ready.
// Unlike the generated registration-only script, the client also handles
// updates when an already-open tab is still using an older route table.
if (import.meta.env.PROD && 'serviceWorker' in navigator) {
  let controller = navigator.serviceWorker.controller
  navigator.serviceWorker.addEventListener('controllerchange', () => {
    const next = navigator.serviceWorker.controller
    if (controller && next && next !== controller) window.location.reload()
    controller = next
  })
  void navigator.serviceWorker.register('/sw.js', { updateViaCache: 'none' }).catch(() => {
    // Service worker registration must not prevent the panel from loading.
  })
}

// A deploy may remove a lazy route chunk while an older tab is open. Re-fetch
// the current app shell once, without endlessly reloading on network failures.
window.addEventListener('vite:preloadError', (event) => {
  if (!navigator.onLine) return
  try {
    const key = 'tg-signpulse-preload-retry'
    const last = Number(sessionStorage.getItem(key) || 0)
    if (Date.now() - last < 30_000) return
    sessionStorage.setItem(key, String(Date.now()))
    event.preventDefault()
    window.location.reload()
  } catch {
    // Storage is unavailable: surface the normal load error instead of looping.
  }
})

const app = createApp(App)
app.use(createPinia())
app.use(router)
app.use(i18n)
app.mount('#app')
