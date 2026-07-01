import React, { useState, useEffect, useRef } from 'react';

const API_BASE = `http://${window.location.hostname}:4000/api`;
const WS_URL = `ws://${window.location.hostname}:4000/ws`;

export default function App() {
  const [token, setToken] = useState(localStorage.getItem('token') || '');
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [loginError, setLoginError] = useState('');
  
  // Dashboard States
  const [cameras, setCameras] = useState([]);
  const [activeAlerts, setActiveAlerts] = useState([]);
  const [selectedCamera, setSelectedCamera] = useState(null);
  const [filter, setFilter] = useState('all'); // all, online, offline
  const [historicalMetrics, setHistoricalMetrics] = useState([]);
  const [wsConnected, setWsConnected] = useState(false);
  const [packetCount, setPacketCount] = useState(0);
  const [currentPage, setCurrentPage] = useState(1);
  const itemsPerPage = 6;
  const [liveFrames, setLiveFrames] = useState({});
  const [searchQuery, setSearchQuery] = useState('');
  const [showInspectModal, setShowInspectModal] = useState(false);
  
  // Filter cameras
  const filteredCameras = cameras.filter(cam => {
    if (filter === 'online' && cam.status !== 'online') return false;
    if (filter === 'offline' && cam.status !== 'offline') return false;
    if (filter === 'connecting' && cam.status !== 'connecting') return false;
    if (searchQuery) {
      const q = searchQuery.toLowerCase().trim();
      return cam.name.toLowerCase().includes(q) || cam.channel.toString().includes(q);
    }
    return true;
  });

  // Pagination calculations
  const indexOfLastItem = currentPage * itemsPerPage;
  const indexOfFirstItem = indexOfLastItem - itemsPerPage;
  const currentCameras = filteredCameras.slice(indexOfFirstItem, indexOfLastItem);
  const totalPages = Math.ceil(filteredCameras.length / itemsPerPage);

  // Calculate statistics
  const onlineCount = cameras.filter(c => c.status === 'online').length;
  const connectingCount = cameras.filter(c => c.status === 'connecting').length;
  const offlineCount = cameras.filter(c => c.status === 'offline').length;

  const wsRef = useRef(null);

  // Auto-login if token exists
  useEffect(() => {
    if (token) {
      fetchCameras();
      initWebSocket();
    }
    return () => {
      if (wsRef.current) {
        wsRef.current.onclose = null;
        wsRef.current.onerror = null;
        wsRef.current.onmessage = null;
        wsRef.current.onopen = null;
        try {
          wsRef.current.close();
        } catch (e) {}
      }
    };
  }, [token]);

  // Handle selected camera metrics fetching
  useEffect(() => {
    if (selectedCamera && token) {
      fetchHistoricalMetrics(selectedCamera.id);
      
      // Setup polling for historical charts
      const interval = setInterval(() => {
        fetchHistoricalMetrics(selectedCamera.id);
      }, 3000);
      
      return () => clearInterval(interval);
    }
  }, [selectedCamera, token]);

  const handleLogin = async (e) => {
    e.preventDefault();
    setLoginError('');
    try {
      const res = await fetch(`${API_BASE}/auth/login`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ username, password }),
      });
      const data = await res.json();
      if (res.ok) {
        localStorage.setItem('token', data.token);
        setToken(data.token);
      } else {
        setLoginError(data.error || 'Login failed');
      }
    } catch (err) {
      setLoginError('Could not connect to backend server.');
    }
  };

  const handleLogout = () => {
    localStorage.removeItem('token');
    setToken('');
    if (wsRef.current) {
      wsRef.current.onclose = null;
      wsRef.current.onerror = null;
      wsRef.current.onmessage = null;
      wsRef.current.onopen = null;
      try {
        wsRef.current.close();
      } catch (e) {}
      wsRef.current = null;
    }
    setCameras([]);
    setActiveAlerts([]);
    setSelectedCamera(null);
    setShowInspectModal(false);
  };

  const handleNavigateCamera = (direction) => {
    if (!selectedCamera) return;
    const targetChannel = selectedCamera.channel + direction;
    if (targetChannel >= 1 && targetChannel <= 400) {
      const targetCam = cameras.find(c => c.channel === targetChannel);
      if (targetCam) {
        setSelectedCamera(targetCam);
      }
    }
  };

  const handleJumpToCamera = (channelNum) => {
    const targetCam = cameras.find(c => c.channel === channelNum);
    if (targetCam) {
      setSelectedCamera(targetCam);
    }
  };

  const handleCloseModal = () => {
    setShowInspectModal(false);
  };

  const fetchCameras = async () => {
    try {
      const res = await fetch(`${API_BASE}/cameras`, {
        headers: { 'Authorization': `Bearer ${token}` }
      });
      if (res.ok) {
        const data = await res.json();
        setCameras(data);
        if (data.length > 0 && !selectedCamera) {
          setSelectedCamera(data[0]);
        }
      }
    } catch (err) {
      console.error('Error fetching cameras:', err);
    }
  };

  const fetchHistoricalMetrics = async (camId) => {
    try {
      const res = await fetch(`${API_BASE}/cameras/${camId}/metrics`, {
        headers: { 'Authorization': `Bearer ${token}` }
      });
      if (res.ok) {
        const data = await res.json();
        setHistoricalMetrics(data);
      }
    } catch (err) {
      console.error('Error fetching metrics:', err);
    }
  };

  const initWebSocket = () => {
    if (wsRef.current && (wsRef.current.readyState === WebSocket.OPEN || wsRef.current.readyState === WebSocket.CONNECTING)) {
      console.log('WS Connection already open or connecting, skipping init');
      return;
    }

    if (wsRef.current) {
      wsRef.current.onclose = null;
      wsRef.current.onerror = null;
      wsRef.current.onmessage = null;
      wsRef.current.onopen = null;
      try {
        wsRef.current.close();
      } catch (e) {}
    }
    
    wsRef.current = new WebSocket(WS_URL);
    
    wsRef.current.onopen = () => {
      setWsConnected(true);
      console.log('WS Connection opened');
    };
    
    wsRef.current.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data);
        if (data.type === 'state-update') {
          setCameras(data.cameras);
          setActiveAlerts(data.activeAlerts);
          setPacketCount(prev => prev + data.cameras.length);
          
          // Update currently selected camera live reference
          if (selectedCamera) {
            const updated = data.cameras.find(c => c.id === selectedCamera.id);
            if (updated) {
              setSelectedCamera(updated);
            }
          }
        } else if (data.type === 'frame') {
          setLiveFrames(prev => ({
            ...prev,
            [data.cameraId]: `data:image/jpeg;base64,${data.frame}`
          }));
        }
      } catch (err) {
        console.error('Error parsing WS message:', err);
      }
    };
    
    wsRef.current.onclose = () => {
      setWsConnected(false);
      console.log('WS Connection closed, retrying in 3s...');
      setTimeout(() => {
        if (token) initWebSocket();
      }, 3000);
    };
  };

  // Send active camera subscriptions when current page cameras, selected camera, or search changes
  useEffect(() => {
    if (wsConnected && wsRef.current && wsRef.current.readyState === WebSocket.OPEN) {
      // Only stream cameras currently visible on this page (max 6)
      const visibleIds = currentCameras.map(c => c.id);

      // Also include the selected/featured camera if it's not already in the visible set
      if (selectedCamera && !visibleIds.includes(selectedCamera.id)) {
        visibleIds.push(selectedCamera.id);
      }

      wsRef.current.send(JSON.stringify({
        type: 'subscribe',
        featuredId: selectedCamera ? selectedCamera.id : null,
        cameraIds: visibleIds
      }));
    }
  }, [currentPage, filter, cameras, selectedCamera, searchQuery, wsConnected]);

  const handleResolveAlert = async (alertId) => {
    try {
      const res = await fetch(`${API_BASE}/alerts/resolve/${alertId}`, {
        method: 'POST',
        headers: { 'Authorization': `Bearer ${token}` }
      });
      if (res.ok) {
        setActiveAlerts(prev => prev.filter(a => a.id !== alertId));
      }
    } catch (err) {
      console.error('Error resolving alert:', err);
    }
  };



  // Render SVG charts
  const renderSVGChart = (data, key, strokeColor, maxVal) => {
    if (!data || data.length < 2) {
      return (
        <div style={{ display: 'flex', height: '100%', alignItems: 'center', justifyContent: 'center', color: '#9ca3af', fontSize: '0.8rem' }}>
          Awaiting metrics transmission...
        </div>
      );
    }
    
    const width = 300;
    const height = 110;
    const padding = 15;
    
    const points = data.map((d, i) => {
      const x = padding + (i * (width - padding * 2)) / (data.length - 1);
      const val = d[key] || 0;
      const y = height - padding - (val * (height - padding * 2)) / (maxVal || 30);
      return { x, y };
    });
    
    const pathD = `M ${points[0].x} ${points[0].y} ` + points.slice(1).map(p => `L ${p.x} ${p.y}`).join(' ');
    const areaD = `${pathD} L ${points[points.length - 1].x} ${height - padding} L ${points[0].x} ${height - padding} Z`;
    
    return (
      <svg viewBox={`0 0 ${width} ${height}`} width="100%" height="100%">
        <defs>
          <linearGradient id={`grad-${key}`} x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor={strokeColor} stopOpacity="0.3"/>
            <stop offset="100%" stopColor={strokeColor} stopOpacity="0.0"/>
          </linearGradient>
        </defs>
        {/* Horizontal grid lines */}
        <line x1={padding} y1={padding} x2={width - padding} y2={padding} stroke="rgba(255,255,255,0.05)" strokeDasharray="3,3" />
        <line x1={padding} y1={height / 2} x2={width - padding} y2={height / 2} stroke="rgba(255,255,255,0.05)" strokeDasharray="3,3" />
        <line x1={padding} y1={height - padding} x2={width - padding} y2={height - padding} stroke="rgba(255,255,255,0.1)" />
        
        {/* Chart Area */}
        <path d={areaD} fill={`url(#grad-${key})`} />
        
        {/* Chart Line */}
        <path d={pathD} fill="none" stroke={strokeColor} strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round" />
        
        {/* Data points */}
        {points.map((p, idx) => (
          <circle key={idx} cx={p.x} cy={p.y} r="2.5" fill="#ffffff" stroke={strokeColor} strokeWidth="1" />
        ))}
      </svg>
    );
  };

  // --- LOGIN INTERFACE ---
  if (!token) {
    return (
      <div className="login-wrapper">
        <div className="glass-panel login-card">
          <div className="login-logo">
            <h1>UNIVIEW CAM</h1>
            <p style={{ color: 'var(--text-secondary)', fontSize: '0.9rem', marginTop: '4px' }}>
              Real-time Camera Ingest & Analytics
            </p>
          </div>
          
          <form onSubmit={handleLogin} style={{ display: 'flex', flexDirection: 'column', gap: '20px' }}>
            <div style={{ display: 'flex', flexDirection: 'column', gap: '8px' }}>
              <label style={{ fontSize: '0.85rem', fontWeight: 600, color: 'var(--text-secondary)' }}>Username</label>
              <input 
                id="username-input"
                type="text" 
                className="glass-input" 
                placeholder="Username"
                value={username}
                onChange={(e) => setUsername(e.target.value)}
                required
              />
            </div>
            
            <div style={{ display: 'flex', flexDirection: 'column', gap: '8px' }}>
              <label style={{ fontSize: '0.85rem', fontWeight: 600, color: 'var(--text-secondary)' }}>Password</label>
              <input 
                id="password-input"
                type="password" 
                className="glass-input" 
                placeholder="Password"
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                required
              />
            </div>
            
            {loginError && (
              <p style={{ color: 'var(--accent-red)', fontSize: '0.85rem', fontWeight: 500, textAlign: 'center' }}>
                {loginError}
              </p>
            )}
            
            <button id="login-submit-btn" type="submit" className="btn-primary" style={{ marginTop: '8px' }}>
              Access Dashboard
            </button>
          </form>
          
          {/* Credentials guide hidden for security */}
        </div>
      </div>
    );
  }

  // --- DASHBOARD INTERFACE ---
  return (
    <div className="app-container">
      {/* Top Header */}
      <header className="dashboard-header">
        <div className="logo-group">
          <h2>UNIVIEW DASHBOARD</h2>
          <div style={{ display: 'flex', alignItems: 'center', gap: '8px', marginTop: '2px' }}>
            <span className={`pulse-dot ${wsConnected ? 'online' : 'offline'}`}></span>
            <span style={{ fontSize: '0.75rem', color: 'var(--text-secondary)', fontWeight: 600 }}>
              {wsConnected ? 'LIVE FEED CONNECTED' : 'FEED DISCONNECTED'}
            </span>
          </div>
        </div>
        
        <div style={{ display: 'flex', alignItems: 'center', gap: '20px' }}>
          <div style={{ display: 'flex', gap: '16px', fontSize: '0.85rem' }}>
            <span>Online: <strong style={{ color: 'var(--accent-green)' }}>{onlineCount}</strong></span>
            <span>Connecting: <strong style={{ color: 'var(--accent-amber)' }}>{connectingCount}</strong></span>
            <span>Offline: <strong style={{ color: 'var(--accent-red)' }}>{offlineCount}</strong></span>
          </div>
          <button id="logout-btn" onClick={handleLogout} className="resolve-btn" style={{ padding: '6px 12px' }}>
            Sign Out
          </button>
        </div>
      </header>

      {/* Main Workspace */}
      <div className="dashboard-main">
        {/* Left Area: Live Grid + Featured Feed */}
        <div className="dashboard-content">
          {/* Featured Active Stream Panel */}
          {selectedCamera && (
            <div className="glass-panel" style={{ display: 'flex', flexDirection: 'column', gap: '16px', padding: '20px', overflow: 'hidden' }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                <div>
                  <h3 style={{ fontSize: '1.2rem', fontWeight: 700 }}>{selectedCamera.name}</h3>
                  <span style={{ fontSize: '0.8rem', color: 'var(--text-secondary)' }}>Active Channel Feed</span>
                </div>
                <div className="camera-badge" style={{ position: 'relative', top: '0', left: '0' }}>
                  <span className={`pulse-dot ${selectedCamera.status}`}></span>
                  {selectedCamera.status.toUpperCase()}
                </div>
              </div>
              
              {/* Large Live Stream Element */}
              <div className="camera-preview" style={{ borderRadius: '12px', border: '1px solid rgba(255,255,255,0.1)', background: '#080c14', maxHeight: '480px', display: 'flex', alignItems: 'center', justifyContent: 'center' }}>
                {liveFrames[selectedCamera.id] ? (
                  <img 
                    src={liveFrames[selectedCamera.id]} 
                    alt={selectedCamera.name} 
                    style={{ width: '100%', height: '100%', objectFit: 'contain' }}
                  />
                ) : (
                  <div style={{ color: 'var(--text-secondary)', padding: '40px 0' }}>
                    Awaiting camera stream connection...
                  </div>
                )}
                {selectedCamera.motion_detected === 1 && (
                  <div style={{ position: 'absolute', top: '16px', right: '16px', background: 'rgba(239, 68, 68, 0.9)', color: 'white', padding: '6px 12px', borderRadius: '4px', fontSize: '0.75rem', fontWeight: 'bold', border: '1px solid white' }} className="animate-slide-in">
                    MOTION DETECTED
                  </div>
                )}
              </div>
            </div>
          )}

          {/* Grid Filtering & Actions */}
          <div className="camera-grid-container">
            <div className="camera-grid-header">
              <h3 style={{ fontSize: '1rem', fontWeight: 700 }}>CAMERA CHANNELS (D1 - D400)</h3>
              <div style={{ display: 'flex', gap: '12px', alignItems: 'center', flexWrap: 'wrap' }}>
                <input
                  type="text"
                  placeholder="Search Camera (e.g. D12)..."
                  className="glass-input"
                  style={{ padding: '6px 12px', fontSize: '0.85rem', width: '220px', height: '32px' }}
                  value={searchQuery}
                  onChange={(e) => { setSearchQuery(e.target.value); setCurrentPage(1); }}
                />
                <div className="filter-bar">
                  <button className={`filter-chip ${filter === 'all' ? 'active' : ''}`} onClick={() => { setFilter('all'); setCurrentPage(1); }}>All Cams</button>
                  <button className={`filter-chip ${filter === 'online' ? 'active' : ''}`} onClick={() => { setFilter('online'); setCurrentPage(1); }}>Online Cams</button>
                  <button className={`filter-chip ${filter === 'offline' ? 'active' : ''}`} onClick={() => { setFilter('offline'); setCurrentPage(1); }}>Offline Cams</button>
                  <button className={`filter-chip ${filter === 'connecting' ? 'active' : ''}`} onClick={() => { setFilter('connecting'); setCurrentPage(1); }}>Connecting Cams</button>
                </div>
              </div>
            </div>

            {/* Scrollable Camera Cards Grid */}
            <div className="camera-grid">
              {currentCameras.map(cam => (
                <div 
                  key={cam.id} 
                  className={`glass-panel camera-card ${selectedCamera?.id === cam.id ? 'selected' : ''}`}
                  onClick={() => {
                    setSelectedCamera(cam);
                    setShowInspectModal(true);
                  }}
                >
                  <div className="camera-preview" style={{ background: '#0e1420', position: 'relative', overflow: 'hidden' }}>
                    {liveFrames[cam.id] ? (
                      <img 
                        src={liveFrames[cam.id]} 
                        alt={cam.name} 
                        style={{ width: '100%', height: '100%', objectFit: 'cover' }}
                      />
                    ) : (
                      /* Static camera icon placeholder */
                      <div style={{ display: 'flex', flexDirection: 'column', alignItems: 'center', justifyContent: 'center', height: '100%', gap: '8px' }}>
                        <svg width="32" height="32" viewBox="0 0 24 24" fill="none" stroke="rgba(255, 255, 255, 0.4)" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round">
                          <path d="M23 19a2 2 0 0 1-2 2H3a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h4l2-3h6l2 3h4a2 2 0 0 1 2 2z"/>
                          <circle cx="12" cy="13" r="4"/>
                        </svg>
                        <span style={{ fontSize: '0.75rem', fontWeight: 500, color: 'var(--text-secondary)' }}>
                          {cam.status === 'online' ? 'STREAM READY' : cam.status === 'connecting' ? 'CONNECTING...' : 'OFFLINE'}
                        </span>
                      </div>
                    )}
                    {/* Play hover overlay */}
                    <div className="play-overlay" style={{ position: 'absolute', inset: 0, background: 'rgba(6, 182, 212, 0.15)', display: 'flex', alignItems: 'center', justifyContent: 'center', opacity: 0, transition: 'opacity 0.2s ease' }}>
                      <div style={{ background: 'var(--accent-cyan)', borderRadius: '50%', width: '40px', height: '40px', display: 'flex', alignItems: 'center', justifyContent: 'center', boxShadow: '0 0 15px var(--glow-cyan)' }}>
                        <svg width="18" height="18" viewBox="0 0 24 24" fill="white" stroke="white" strokeWidth="2">
                          <polygon points="5 3 19 12 5 21 5 3"/>
                        </svg>
                      </div>
                    </div>
                    <div className="camera-badge">
                      <span className={`pulse-dot ${cam.status}`}></span>
                      D{cam.channel}
                    </div>
                  </div>
                  <div className="camera-info">
                    <span style={{ fontSize: '0.9rem', fontWeight: 600 }}>{cam.name}</span>
                    <div className="camera-stats" style={{ display: 'flex', justifyContent: 'space-between' }}>
                      <span>Status: <strong style={{ color: cam.status === 'online' ? 'var(--accent-green)' : cam.status === 'connecting' ? 'var(--accent-amber)' : 'var(--accent-red)' }}>{cam.status.toUpperCase()}</strong></span>
                    </div>
                  </div>
                </div>
              ))}
            </div>

            {/* Pagination Controls */}
            {totalPages > 1 && (
              <div style={{ display: 'flex', justifyContent: 'center', gap: '8px', marginTop: '24px', flexWrap: 'wrap' }}>
                <button 
                  onClick={() => setCurrentPage(prev => Math.max(prev - 1, 1))} 
                  disabled={currentPage === 1}
                  className="resolve-btn"
                  style={{ padding: '6px 14px', opacity: currentPage === 1 ? 0.5 : 1 }}
                >
                  Previous
                </button>
                
                {Array.from({ length: totalPages }).map((_, idx) => {
                  const page = idx + 1;
                  if (page === 1 || page === totalPages || (page >= currentPage - 2 && page <= currentPage + 2)) {
                    return (
                      <button
                        key={page}
                        onClick={() => setCurrentPage(page)}
                        className={`filter-chip ${currentPage === page ? 'active' : ''}`}
                        style={{ padding: '4px 10px', fontSize: '0.8rem' }}
                      >
                        {page}
                      </button>
                    );
                  } else if (page === currentPage - 3 || page === currentPage + 3) {
                    return <span key={page} style={{ color: 'var(--text-secondary)', alignSelf: 'center' }}>...</span>;
                  }
                  return null;
                })}
                
                <button 
                  onClick={() => setCurrentPage(prev => Math.min(prev + 1, totalPages))} 
                  disabled={currentPage === totalPages}
                  className="resolve-btn"
                  style={{ padding: '6px 14px', opacity: currentPage === totalPages ? 0.5 : 1 }}
                >
                  Next
                </button>
              </div>
            )}
          </div>
        </div>

        {/* Right Area: System Status + Alerts List */}
        <div className="alerts-sidebar">
          {/* Camera Inspection Details Panel */}
          {selectedCamera && (
            <div className="glass-panel" style={{ display: 'flex', flexDirection: 'column', gap: '16px', padding: '20px', marginBottom: '20px' }}>
              <h3 style={{ fontSize: '1rem', fontWeight: 700, borderBottom: '1px solid rgba(255,255,255,0.1)', paddingBottom: '8px' }}>
                CAMERA DIAGNOSTICS
              </h3>
              <div style={{ display: 'flex', flexDirection: 'column', gap: '12px', fontSize: '0.85rem' }}>
                <div style={{ display: 'flex', justifyContent: 'space-between' }}>
                  <span style={{ color: 'var(--text-secondary)' }}>Name:</span>
                  <span style={{ fontWeight: 600 }}>{selectedCamera.name}</span>
                </div>
                <div style={{ display: 'flex', justifyContent: 'space-between' }}>
                  <span style={{ color: 'var(--text-secondary)' }}>Channel ID:</span>
                  <span style={{ fontWeight: 600 }}>D{selectedCamera.channel}</span>
                </div>
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                  <span style={{ color: 'var(--text-secondary)' }}>Stream Status:</span>
                  <span style={{ 
                    display: 'inline-flex', 
                    alignItems: 'center', 
                    gap: '6px', 
                    padding: '4px 10px', 
                    borderRadius: '6px', 
                    fontSize: '0.75rem', 
                    fontWeight: 600, 
                    background: selectedCamera.status === 'online' ? 'rgba(16, 185, 129, 0.15)' : selectedCamera.status === 'connecting' ? 'rgba(245, 158, 11, 0.15)' : 'rgba(239, 68, 68, 0.15)',
                    color: selectedCamera.status === 'online' ? 'var(--accent-green)' : selectedCamera.status === 'connecting' ? 'var(--accent-amber)' : 'var(--accent-red)',
                    border: `1px solid ${selectedCamera.status === 'online' ? 'rgba(16, 185, 129, 0.3)' : selectedCamera.status === 'connecting' ? 'rgba(245, 158, 11, 0.3)' : 'rgba(239, 68, 68, 0.3)'}`
                  }}>
                    <span className={`pulse-dot ${selectedCamera.status}`} style={{ margin: 0, width: '6px', height: '6px' }}></span>
                    {selectedCamera.status.toUpperCase()}
                  </span>
                </div>
                <div style={{ display: 'flex', justifyContent: 'space-between' }}>
                  <span style={{ color: 'var(--text-secondary)' }}>Last Transmit:</span>
                  <span>{selectedCamera.last_seen ? new Date(selectedCamera.last_seen).toLocaleTimeString() : 'N/A'}</span>
                </div>

              </div>
            </div>
          )}

          {/* Active Alerts Panel */}
          <div className="glass-panel alerts-panel">
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
              <h3 style={{ fontSize: '1rem', fontWeight: 700 }}>SYSTEM ALERTS</h3>
              {activeAlerts.length > 0 && (
                <span style={{ background: 'var(--accent-red)', color: 'white', fontSize: '0.75rem', fontWeight: 'bold', padding: '2px 8px', borderRadius: '10px' }}>
                  {activeAlerts.length}
                </span>
              )}
            </div>
            
            <div className="alerts-list">
              {activeAlerts.length === 0 ? (
                <div style={{ textAlign: 'center', color: 'var(--text-secondary)', padding: '20px 0', fontSize: '0.85rem' }}>
                  No active system anomalies.
                </div>
              ) : (
                activeAlerts.map(alert => (
                  <div 
                    key={alert.id} 
                    className={`alert-item ${alert.type === 'CAMERA_OFFLINE' ? 'critical' : 'warning'}`}
                  >
                    <div className="alert-item-header">
                      <span>{alert.type.replace('_', ' ')}</span>
                      <span className="alert-time">{new Date(alert.timestamp).toLocaleTimeString()}</span>
                    </div>
                    <div className="alert-message">{alert.description}</div>
                    <button 
                      className="resolve-btn"
                      onClick={() => handleResolveAlert(alert.id)}
                      style={{ marginTop: '4px' }}
                    >
                      Acknowledge
                    </button>
                  </div>
                ))
              )}
            </div>
          </div>
        </div>
      </div>

      {/* Premium Glassmorphic Inspection Modal */}
      {showInspectModal && selectedCamera && (
        <div className="modal-overlay" onClick={handleCloseModal}>
          <div className="modal-content" onClick={(e) => e.stopPropagation()}>
            {/* Modal Left Area: Live Stream Feed */}
            <div style={{ display: 'flex', flexDirection: 'column', gap: '16px', padding: '24px', background: '#070a13', position: 'relative' }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                <div>
                  <h3 style={{ fontSize: '1.25rem', fontWeight: 700, margin: 0 }}>
                    {selectedCamera.name}
                  </h3>
                  <span style={{ fontSize: '0.8rem', color: 'var(--text-secondary)' }}>
                    Live Inspection Monitor
                  </span>
                </div>
                
                {/* Navigation controls */}
                <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                  <button 
                    className="resolve-btn" 
                    style={{ padding: '6px 12px', display: 'flex', alignItems: 'center', gap: '4px' }}
                    onClick={() => handleNavigateCamera(-1)}
                    disabled={selectedCamera.channel === 1}
                  >
                    &larr; Prev
                  </button>
                  
                  <div style={{ display: 'flex', alignItems: 'center', gap: '6px', background: 'rgba(255,255,255,0.05)', padding: '4px 8px', borderRadius: '6px', border: '1px solid rgba(255,255,255,0.1)' }}>
                    <span style={{ fontSize: '0.75rem', color: 'var(--text-secondary)' }}>Go to D</span>
                    <input 
                      type="number" 
                      min="1" 
                      max="400" 
                      placeholder="Ch"
                      style={{ width: '45px', background: 'transparent', border: 'none', color: 'white', outline: 'none', fontSize: '0.85rem', fontWeight: 'bold', textAlign: 'center' }}
                      onKeyDown={(e) => {
                        if (e.key === 'Enter') {
                          const val = parseInt(e.target.value, 10);
                          if (val >= 1 && val <= 400) {
                            handleJumpToCamera(val);
                            e.target.value = '';
                          }
                        }
                      }}
                    />
                  </div>
                  
                  <button 
                    className="resolve-btn" 
                    style={{ padding: '6px 12px', display: 'flex', alignItems: 'center', gap: '4px' }}
                    onClick={() => handleNavigateCamera(1)}
                    disabled={selectedCamera.channel === 400}
                  >
                    Next &rarr;
                  </button>
                </div>
              </div>

              {/* Large Video Preview Inside Modal */}
              <div className="camera-preview" style={{ flex: 1, minHeight: '320px', borderRadius: '12px', border: '1px solid rgba(255,255,255,0.1)', background: '#020408', display: 'flex', alignItems: 'center', justifyContent: 'center', position: 'relative' }}>
                {liveFrames[selectedCamera.id] ? (
                  <img 
                    src={liveFrames[selectedCamera.id]} 
                    alt={selectedCamera.name} 
                    style={{ width: '100%', height: '100%', objectFit: 'contain' }}
                  />
                ) : (
                  <div style={{ display: 'flex', flexDirection: 'column', alignItems: 'center', gap: '12px', color: 'var(--text-secondary)' }}>
                    <span className="pulse-dot connecting" style={{ width: '12px', height: '12px' }}></span>
                    <span>Connecting and establishing real RTSP link...</span>
                  </div>
                )}
                {selectedCamera.motion_detected === 1 && (
                  <div style={{ position: 'absolute', top: '16px', right: '16px', background: 'rgba(239, 68, 68, 0.9)', color: 'white', padding: '6px 12px', borderRadius: '4px', fontSize: '0.75rem', fontWeight: 'bold', border: '1px solid white', zIndex: 10 }} className="animate-slide-in">
                    MOTION DETECTED
                  </div>
                )}
              </div>

              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                <span style={{ fontSize: '0.75rem', color: 'var(--text-secondary)' }}>
                  RTSP Source URL: Confidential (Ingested securely over UDP)
                </span>
                <button className="btn-primary" onClick={handleCloseModal} style={{ padding: '8px 20px', fontSize: '0.9rem' }}>
                  Close Inspection
                </button>
              </div>
            </div>

            {/* Modal Right Area: Sidebar Diagnostics */}
            <div style={{ padding: '24px', background: 'rgba(16, 24, 40, 0.98)', borderLeft: '1px solid rgba(255,255,255,0.1)', display: 'flex', flexDirection: 'column', gap: '20px', overflowY: 'auto' }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', borderBottom: '1px solid rgba(255,255,255,0.1)', paddingBottom: '12px' }}>
                <h4 style={{ fontSize: '1rem', fontWeight: 700, margin: 0 }}>
                  INSPECT DIAGNOSTICS
                </h4>
                <button 
                  onClick={handleCloseModal} 
                  style={{ background: 'transparent', border: 'none', color: 'var(--text-secondary)', cursor: 'pointer', fontSize: '1.2rem', fontWeight: 'bold' }}
                >
                  &times;
                </button>
              </div>

              <div style={{ display: 'flex', flexDirection: 'column', gap: '12px', fontSize: '0.85rem' }}>
                <div style={{ display: 'flex', justifyContent: 'space-between' }}>
                  <span style={{ color: 'var(--text-secondary)' }}>Camera Name:</span>
                  <span style={{ fontWeight: 600 }}>{selectedCamera.name}</span>
                </div>
                <div style={{ display: 'flex', justifyContent: 'space-between' }}>
                  <span style={{ color: 'var(--text-secondary)' }}>Channel:</span>
                  <span style={{ fontWeight: 600 }}>D{selectedCamera.channel}</span>
                </div>
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                  <span style={{ color: 'var(--text-secondary)' }}>Status:</span>
                  <span style={{ 
                    display: 'inline-flex', 
                    alignItems: 'center', 
                    gap: '6px', 
                    padding: '2px 8px', 
                    borderRadius: '4px', 
                    fontSize: '0.75rem', 
                    fontWeight: 600, 
                    background: selectedCamera.status === 'online' ? 'rgba(16, 185, 129, 0.15)' : selectedCamera.status === 'connecting' ? 'rgba(245, 158, 11, 0.15)' : 'rgba(239, 68, 68, 0.15)',
                    color: selectedCamera.status === 'online' ? 'var(--accent-green)' : selectedCamera.status === 'connecting' ? 'var(--accent-amber)' : 'var(--accent-red)',
                    border: `1px solid ${selectedCamera.status === 'online' ? 'rgba(16, 185, 129, 0.3)' : selectedCamera.status === 'connecting' ? 'rgba(245, 158, 11, 0.3)' : 'rgba(239, 68, 68, 0.3)'}`
                  }}>
                    <span className={`pulse-dot ${selectedCamera.status}`} style={{ margin: 0, width: '6px', height: '6px' }}></span>
                    {selectedCamera.status.toUpperCase()}
                  </span>
                </div>
                <div style={{ display: 'flex', justifyContent: 'space-between' }}>
                  <span style={{ color: 'var(--text-secondary)' }}>Last Seen:</span>
                  <span>{selectedCamera.last_seen ? new Date(selectedCamera.last_seen).toLocaleTimeString() : 'N/A'}</span>
                </div>

              </div>

              {/* Active Alerts for this specific camera */}
              <div style={{ marginTop: '10px' }}>
                <h5 style={{ fontSize: '0.85rem', fontWeight: 600, color: 'var(--text-secondary)', marginBottom: '8px' }}>
                  CAMERA ANOMALIES
                </h5>
                <div style={{ display: 'flex', flexDirection: 'column', gap: '8px' }}>
                  {activeAlerts.filter(a => a.camera_id === selectedCamera.id).length === 0 ? (
                    <div style={{ fontSize: '0.8rem', color: 'var(--text-secondary)', padding: '10px', background: 'rgba(255,255,255,0.01)', borderRadius: '6px', textAlign: 'center' }}>
                      No active anomalies.
                    </div>
                  ) : (
                    activeAlerts.filter(a => a.camera_id === selectedCamera.id).map(alert => (
                      <div 
                        key={alert.id} 
                        className={`alert-item ${alert.type === 'CAMERA_OFFLINE' ? 'critical' : 'warning'}`}
                        style={{ padding: '8px 12px' }}
                      >
                        <div className="alert-item-header" style={{ fontSize: '0.7rem' }}>
                          <span>{alert.type.replace('_', ' ')}</span>
                        </div>
                        <div className="alert-message" style={{ fontSize: '0.75rem' }}>{alert.description}</div>
                        <button 
                          className="resolve-btn"
                          onClick={() => handleResolveAlert(alert.id)}
                          style={{ marginTop: '4px', fontSize: '0.65rem' }}
                        >
                          Acknowledge
                        </button>
                      </div>
                    ))
                  )}
                </div>
              </div>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
