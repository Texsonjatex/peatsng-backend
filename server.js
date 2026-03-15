require('dotenv').config();
const express    = require('express');
const http       = require('http');
const { Server } = require('socket.io');
const mqtt       = require('mqtt');
const cors       = require('cors');
const { createClient } = require('@supabase/supabase-js');
const twilio     = require('twilio')(process.env.TWILIO_SID, process.env.TWILIO_TOKEN);

const app    = express();
const server = http.createServer(app);
const io     = new Server(server, { cors: { origin: "*" } });

app.use(cors());
app.use(express.json());

// Supabase
const supabase = createClient(process.env.SUPABASE_URL, process.env.SUPABASE_KEY);

// ── REST API ──────────────────────────────────────────────
app.get('/api/health', (req, res) => res.json({ status: 'ok' }));

app.get('/api/user/:deviceId', async (req, res) => {
  const { data, error } = await supabase
    .from('users')
    .select('*, next_of_kin(*)')
    .eq('device_id', req.params.deviceId)
    .single();
  if (error) return res.status(404).json({ error: 'User not found' });
  res.json(data);
});

app.get('/api/alerts', async (req, res) => {
  const { data, error } = await supabase
    .from('sos_alerts')
    .select('*')
    .order('created_at', { ascending: false })
    .limit(50);
  if (error) return res.status(500).json({ error });
  res.json(data);
});

// ── MQTT ──────────────────────────────────────────────────
const mqttClient = mqtt.connect(
  `mqtt://${process.env.MQTT_BROKER}:${process.env.MQTT_PORT}`
);

mqttClient.on('connect', () => {
  console.log('✅ Connected to HiveMQ broker');
  mqttClient.subscribe(process.env.MQTT_TOPIC);
  console.log(`✅ Subscribed to ${process.env.MQTT_TOPIC}`);
});

mqttClient.on('message', async (topic, message) => {
  try {
    const raw = JSON.parse(message.toString());
    console.log(`📨 SOS from ${raw.device_id} at ${raw.lat}, ${raw.lon}`);

    // 1. Fetch user profile
    const { data: user } = await supabase
      .from('users')
      .select('*, next_of_kin(*)')
      .eq('device_id', raw.device_id)
      .single();

    // 2. Save alert to Supabase
    const { error } = await supabase
      .from('sos_alerts')
      .insert([{
        device_id:   raw.device_id,
        timestamp:   raw.timestamp,
        lat:         raw.lat,
        lon:         raw.lon,
        location:    raw.location,
        speed_kmh:   raw.speed_kmh,
        battery_pct: raw.battery_pct,
        gps_valid:   raw.gps_valid,
        signal:      raw.signal,
        status:      'active'
      }]);

    if (error) {
      console.error('❌ Supabase error:', error.message);
    } else {
      console.log('✅ Alert saved to Supabase!');
    }

    // 3. Build enriched alert
    const enrichedAlert = {
      ...raw,
      user_name:    user?.full_name    || 'Unknown',
      blood_type:   user?.blood_type   || 'Unknown',
      medical_info: user?.medical_info || 'None',
      photo_url:    user?.photo_url    || '',
      next_of_kin:  user?.next_of_kin  || []
    };

    // 4. Emit to dashboard via Socket.IO
    io.emit('sos_alert', enrichedAlert);
    console.log(`📡 Alert emitted to ${io.engine.clientsCount} dashboard(s)`);

    // 5. Send SMS to next of kin
    if (user && user.next_of_kin && user.next_of_kin.length > 0) {
      const mapsLink = `https://maps.google.com/?q=${raw.lat},${raw.lon}`;
      const smsBody =
        `🚨 PEATSNG EMERGENCY ALERT\n\n` +
        `${user.full_name} has triggered an SOS alert.\n\n` +
        `📍 Location: ${mapsLink}\n` +
        `🩸 Blood Type: ${user.blood_type}\n` +
        `💊 Medical: ${user.medical_info}\n\n` +
        `Please respond immediately.`;

      for (const kin of user.next_of_kin) {
        try {
          await twilio.messages.create({
            body: smsBody,
            from: process.env.TWILIO_FROM,
            to:   kin.phone
          });
          console.log(`📱 SMS sent to ${kin.name} (${kin.phone})`);
        } catch (smsErr) {
          console.error(`❌ SMS failed for ${kin.phone}: ${smsErr.message}`);
        }
      }
    }

  } catch (err) {
    console.error('❌ Error processing message:', err.message);
  }
});

// ── Start Server ──────────────────────────────────────────
const PORT = process.env.PORT || 3001;
server.listen(PORT, () => {
  console.log(`🚀 PEATSNG Backend running on port ${PORT}`);
});