import React, {useState} from 'react'

export default function Login(){
  const [profileId, setProfileId] = useState('')
  const [message, setMessage] = useState('')

  async function handleSubmit(e){
    e.preventDefault()
    setMessage('')
    try{
      const res = await fetch('/api/login', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ profile_id: profileId })
      })
      const data = await res.json()
      if(!res.ok){
        setMessage(data.error || 'Login failed')
        return
      }
      // Navigate to profile details view (placeholder)
      setMessage('Profile found: ' + (data.profile.profile_id || ''))
    }catch(err){
      setMessage('Network error')
    }
  }

  return (
    <div className="container">
      <h1>Login</h1>
      <form onSubmit={handleSubmit}>
        <div>
          <label>Profile / Barcode ID</label>
          <input value={profileId} onChange={e=>setProfileId(e.target.value)} />
        </div>
        <button type="submit">Login</button>
      </form>
      {message && <p>{message}</p>}
    </div>
  )
}
