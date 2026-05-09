import { createRoot } from 'react-dom/client'
import './index.css'
import App from './App.jsx'

// StrictMode removed — it intentionally double-invokes effects in dev,
// which causes duplicate API calls and WebSocket flapping.
createRoot(document.getElementById('root')).render(<App />)
