const express = require('express');
const mysql = require('mysql2/promise');
const cors = require('cors');
const QRCode = require('qrcode');
const { v4: uuidv4 } = require('uuid');
const { BigQuery } = require('@google-cloud/bigquery');
require('dotenv').config();

const app = express();

app.use(cors({ origin: '*' }));
app.use(express.json());

// =========================================================================
// GOOGLE BIGQUERY ANALYTICS CONFIGURATION
// =========================================================================
const bigquery = new BigQuery({
  projectId: process.env.GOOGLE_CLOUD_PROJECT || 'project-88692543-c0c3-4aa1-a08'
});
const BQ_DATASET = process.env.BQ_DATASET || 'cinema_analytics';
const BQ_TABLE = process.env.BQ_TABLE || 'bookings_fact';

// Asynchronous helper function to stream booking records to BigQuery
async function streamBookingToBigQuery(record) {
  try {
    await bigquery.dataset(BQ_DATASET).table(BQ_TABLE).insert([record]);
    console.log(`📊 BigQuery Analytics: Logged ticket ${record.ticket_id}`);
  } catch (err) {
    console.error('⚠️ BigQuery Streaming Insert Warning:', err.errors ? JSON.stringify(err.errors) : err.message);
  }
}

// =========================================================================
// MYSQL CLOUD SQL DATABASE CONNECTION CONFIGURATION
// =========================================================================
const dbConfig = {
  user: process.env.DB_USER || 'admin',
  password: process.env.DB_PASSWORD || 'Admin@1234',
  database: process.env.DB_NAME || 'cinema_db',
  waitForConnections: true,
  connectionLimit: 10,
  queueLimit: 0,
};

const dbHost = process.env.DB_HOST || '';

if (dbHost.startsWith('/cloudsql/') || dbHost.startsWith('/')) {
  dbConfig.socketPath = dbHost;
} else if (process.env.INSTANCE_CONNECTION_NAME) {
  dbConfig.socketPath = `/cloudsql/${process.env.INSTANCE_CONNECTION_NAME}`;
} else {
  dbConfig.host = dbHost || '127.0.0.1';
  dbConfig.port = process.env.DB_PORT || 3306;
}

const pool = mysql.createPool(dbConfig);

pool.getConnection()
  .then(conn => {
    console.log('✅ Connected successfully to Cloud SQL MySQL (cinema_db)');
    conn.release();
  })
  .catch(err => {
    console.error('❌ Cloud SQL Database connection error:', err.message);
  });

// =========================================================================
// 1. CUSTOMER WEB APP ENDPOINTS
// =========================================================================

app.get('/api/movies', async (req, res) => {
  try {
    const [movies] = await pool.query(
      `SELECT movie_id, title, description, genre, duration_minutes, 
              language, rating, release_date, poster_url, is_active 
       FROM movies 
       WHERE is_active = TRUE 
       ORDER BY created_at DESC`
    );
    res.json({ success: true, movies });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

app.get('/api/movies/:id/shows', async (req, res) => {
  try {
    const { id } = req.params;
    const query = `
      SELECT s.show_id, s.movie_id, s.screen_id, 
             DATE_FORMAT(s.show_date, '%Y-%m-%d') as show_date, 
             s.start_time, s.end_time, s.ticket_price, 
             m.title, sc.screen_name, th.name as theater_name, th.location 
      FROM shows s
      JOIN movies m ON s.movie_id = m.movie_id
      JOIN screens sc ON s.screen_id = sc.screen_id
      JOIN theaters th ON sc.theater_id = th.theater_id
      WHERE s.movie_id = ?
      ORDER BY s.show_date ASC, s.start_time ASC
    `;
    const [shows] = await pool.query(query, [id]);
    res.json({ success: true, shows });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

app.get('/api/shows/:id/seats', async (req, res) => {
  try {
    const showId = req.params.id;

    const [show] = await pool.query('SELECT screen_id FROM shows WHERE show_id = ?', [showId]);
    if (show.length === 0) {
      return res.status(404).json({ success: false, message: 'Show not found' });
    }
    const screenId = show[0].screen_id;

    const [allSeats] = await pool.query(
      'SELECT seat_id, screen_id, seat_number, seat_type FROM seats WHERE screen_id = ? ORDER BY LENGTH(seat_number) ASC, seat_number ASC', 
      [screenId]
    );

    const [bookedSeats] = await pool.query(
      'SELECT seat_id FROM booked_seats WHERE show_id = ?', 
      [showId]
    );
    
    const bookedSeatIds = new Set(bookedSeats.map(b => b.seat_id));

    const seats = allSeats.map(seat => ({
      ...seat,
      is_booked: bookedSeatIds.has(seat.seat_id)
    }));

    res.json({ success: true, seats });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

// POST /api/bookings - Transactional booking + BigQuery Analytics Event
app.post('/api/bookings', async (req, res) => {
  const connection = await pool.getConnection();
  try {
    const { user_id, show_id, seat_ids, user_mobile, user_email, payment_method, total_amount } = req.body;

    if (!show_id || !seat_ids || !seat_ids.length || !user_mobile || !user_email) {
      return res.status(400).json({ success: false, message: 'Missing required booking fields.' });
    }

    await connection.beginTransaction();

    const [existing] = await connection.query(
      'SELECT seat_id FROM booked_seats WHERE show_id = ? AND seat_id IN (?) FOR UPDATE',
      [show_id, seat_ids]
    );

    if (existing.length > 0) {
      await connection.rollback();
      return res.status(400).json({ 
        success: false, 
        message: 'One or more selected seats are already booked! Please select different seats.' 
      });
    }

    // Fetch Seat & Show Metadata for Ticket + BigQuery Record
    const [seatDetails] = await connection.query(
      'SELECT seat_number FROM seats WHERE seat_id IN (?)', 
      [seat_ids]
    );
    const seatsListStr = seatDetails.map(s => s.seat_number).join(', ');

    const [showMeta] = await connection.query(
      `SELECT m.title as movie_title, sc.screen_name, th.name as theater_name
       FROM shows s
       JOIN movies m ON s.movie_id = m.movie_id
       JOIN screens sc ON s.screen_id = sc.screen_id
       JOIN theaters th ON sc.theater_id = th.theater_id
       WHERE s.show_id = ?`,
      [show_id]
    );

    const ticketId = 'TICK-' + uuidv4().substring(0, 8).toUpperCase();

    // 1. Insert into MySQL
    await connection.query(
      `INSERT INTO tickets 
       (ticket_id, user_id, show_id, seats_list, total_amount, user_mobile, user_email, payment_method, payment_status, is_entry_used) 
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PAID', FALSE)`,
      [ticketId, user_id || null, show_id, seatsListStr, total_amount, user_mobile, user_email, payment_method || 'UPI']
    );

    const bookedSeatValues = seat_ids.map(seatId => [ticketId, show_id, seatId]);
    await connection.query(
      'INSERT INTO booked_seats (ticket_id, show_id, seat_id) VALUES ?', 
      [bookedSeatValues]
    );

    await connection.commit();

    // 2. Generate QR Code
    const qrCodeDataUrl = await QRCode.toDataURL(ticketId);

    // 3. STREAM ANALYTICS RECORD TO BIGQUERY (Non-blocking async)
    const bqRecord = {
      ticket_id: ticketId,
      show_id: parseInt(show_id),
      movie_title: showMeta[0]?.movie_title || 'Unknown',
      screen_name: showMeta[0]?.screen_name || 'Unknown',
      theater_name: showMeta[0]?.theater_name || 'Unknown',
      seats_list: seatsListStr,
      seat_count: seat_ids.length,
      total_amount: parseFloat(total_amount),
      payment_method: payment_method || 'UPI',
      user_email: user_email,
      user_mobile: user_mobile,
      booking_timestamp: BigQuery.timestamp(new Date())
    };

    streamBookingToBigQuery(bqRecord);

    res.status(201).json({
      success: true,
      message: 'Booking successful!',
      ticket: { 
        ticket_id: ticketId, 
        seats_list: seatsListStr, 
        total_amount, 
        user_email, 
        qr_code: qrCodeDataUrl 
      }
    });
  } catch (err) {
    await connection.rollback();
    res.status(500).json({ success: false, message: err.message });
  } finally {
    connection.release();
  }
});

app.get('/api/tickets/:id', async (req, res) => {
  try {
    const { id } = req.params;
    const query = `
      SELECT t.*, m.title as movie_title, m.poster_url, 
             DATE_FORMAT(s.show_date, '%Y-%m-%d') as show_date, 
             s.start_time, sc.screen_name, th.name as theater_name 
      FROM tickets t
      JOIN shows s ON t.show_id = s.show_id
      JOIN movies m ON s.movie_id = m.movie_id
      JOIN screens sc ON s.screen_id = sc.screen_id
      JOIN theaters th ON sc.theater_id = th.theater_id
      WHERE t.ticket_id = ?
    `;
    const [rows] = await pool.query(query, [id]);

    if (rows.length === 0) {
      return res.status(404).json({ success: false, message: 'Ticket not found' });
    }

    const qrCodeDataUrl = await QRCode.toDataURL(rows[0].ticket_id);
    res.json({ success: true, ticket: rows[0], qr_code: qrCodeDataUrl });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

app.get('/api/tickets/history/:mobile', async (req, res) => {
  try {
    const { mobile } = req.params;
    const query = `
      SELECT t.ticket_id, t.seats_list, t.total_amount, t.is_entry_used, t.created_at,
             m.title as movie_title, 
             DATE_FORMAT(s.show_date, '%Y-%m-%d') as show_date, 
             s.start_time, sc.screen_name, th.name as theater_name
      FROM tickets t
      JOIN shows s ON t.show_id = s.show_id
      JOIN movies m ON s.movie_id = m.movie_id
      JOIN screens sc ON s.screen_id = sc.screen_id
      JOIN theaters th ON sc.theater_id = th.theater_id
      WHERE t.user_mobile = ?
      ORDER BY t.created_at DESC
    `;
    const [tickets] = await pool.query(query, [mobile]);
    res.json({ success: true, tickets });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

// =========================================================================
// 2. ADMIN PORTAL ENDPOINTS
// =========================================================================

app.post('/api/admin/movies', async (req, res) => {
  try {
    const { title, description, genre, duration_minutes, language, rating, release_date, poster_url } = req.body;

    if (!title || !duration_minutes) {
      return res.status(400).json({ success: false, message: 'Title and duration are required.' });
    }

    const [result] = await pool.query(
      `INSERT INTO movies (title, description, genre, duration_minutes, language, rating, release_date, poster_url) 
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      [title, description || '', genre, duration_minutes, language, rating, release_date || null, poster_url]
    );
    res.status(201).json({ success: true, movie_id: result.insertId, message: 'Movie added successfully' });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

app.delete('/api/admin/movies/:id', async (req, res) => {
  try {
    const { id } = req.params;
    await pool.query('UPDATE movies SET is_active = FALSE WHERE movie_id = ?', [id]);
    res.json({ success: true, message: 'Movie deactivated successfully' });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

app.get('/api/admin/screens', async (req, res) => {
  try {
    const query = `
      SELECT sc.screen_id, sc.screen_name, sc.total_seats, th.name as theater_name, th.city
      FROM screens sc
      JOIN theaters th ON sc.theater_id = th.theater_id
      ORDER BY sc.screen_id ASC
    `;
    const [screens] = await pool.query(query);
    res.json({ success: true, screens });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

app.post('/api/admin/shows', async (req, res) => {
  try {
    const { movie_id, screen_id, show_date, start_time, end_time, ticket_price } = req.body;

    if (!movie_id || !screen_id || !show_date || !start_time || !end_time || !ticket_price) {
      return res.status(400).json({ success: false, message: 'All show schedule fields are required.' });
    }

    const [result] = await pool.query(
      `INSERT INTO shows (movie_id, screen_id, show_date, start_time, end_time, ticket_price) 
       VALUES (?, ?, ?, ?, ?, ?)`,
      [movie_id, screen_id, show_date, start_time, end_time, ticket_price]
    );
    res.status(201).json({ success: true, show_id: result.insertId, message: 'Show scheduled successfully' });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

app.delete('/api/admin/shows/:id', async (req, res) => {
  try {
    const { id } = req.params;
    const [result] = await pool.query('DELETE FROM shows WHERE show_id = ?', [id]);
    
    if (result.affectedRows === 0) {
      return res.status(404).json({ success: false, message: 'Scheduled show not found.' });
    }

    res.json({ success: true, message: 'Show deleted successfully!' });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

app.get('/api/admin/shows/stats', async (req, res) => {
  try {
    const query = `
      SELECT 
        s.show_id, m.title as movie_title, th.name as theater_name, sc.screen_name, sc.total_seats,
        COUNT(bs.booking_seat_id) as filled_seats, 
        (sc.total_seats - COUNT(bs.booking_seat_id)) as remaining_seats,
        DATE_FORMAT(s.show_date, '%Y-%m-%d') as show_date, 
        s.start_time, s.ticket_price
      FROM shows s
      JOIN movies m ON s.movie_id = m.movie_id
      JOIN screens sc ON s.screen_id = sc.screen_id
      JOIN theaters th ON sc.theater_id = th.theater_id
      LEFT JOIN booked_seats bs ON s.show_id = bs.show_id
      GROUP BY s.show_id
      ORDER BY s.show_date DESC, s.start_time ASC
    `;
    const [stats] = await pool.query(query);
    res.json({ success: true, stats });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

app.post('/api/admin/seed-theater', async (req, res) => {
  const connection = await pool.getConnection();
  try {
    await connection.beginTransaction();

    await connection.query('SET FOREIGN_KEY_CHECKS = 0');
    await connection.query('DELETE FROM booked_seats');
    await connection.query('DELETE FROM tickets');
    await connection.query('DELETE FROM shows');
    await connection.query('DELETE FROM seats');
    await connection.query('DELETE FROM screens');
    await connection.query('DELETE FROM theaters');
    await connection.query('SET FOREIGN_KEY_CHECKS = 1');

    const [th] = await connection.query(
      'INSERT INTO theaters (name, location, city, total_screens) VALUES (?, ?, ?, ?)', 
      ['Cineplex Grand Multiplex', 'Downtown Central', 'Metropolis', 4]
    );
    const theaterId = th.insertId;

    const screensData = [
      { name: 'Screen 1 - Standard Cinema', total_seats: 20 },
      { name: 'Screen 2 - IMAX 3D', total_seats: 36 },
      { name: 'Screen 3 - Gold VIP Lounge', total_seats: 12 },
      { name: 'Screen 4 - Dolby Atmos 4K', total_seats: 40 }
    ];

    const screenIds = [];
    for (const sc of screensData) {
      const [scRes] = await connection.query(
        'INSERT INTO screens (theater_id, screen_name, total_seats) VALUES (?, ?, ?)',
        [theaterId, sc.name, sc.total_seats]
      );
      screenIds.push({ id: scRes.insertId, name: sc.name });
    }

    const seatValues = [];

    const sc1Id = screenIds[0].id;
    ['A', 'B'].forEach(row => {
      for (let i = 1; i <= 10; i++) seatValues.push([sc1Id, `${row}${i}`, 'REGULAR']);
    });

    const sc2Id = screenIds[1].id;
    for (let i = 1; i <= 12; i++) seatValues.push([sc2Id, `A${i}`, 'REGULAR']);
    for (let i = 1; i <= 12; i++) seatValues.push([sc2Id, `B${i}`, 'PREMIUM']);
    for (let i = 1; i <= 12; i++) seatValues.push([sc2Id, `C${i}`, 'VIP']);

    const sc3Id = screenIds[2].id;
    ['A', 'B'].forEach(row => {
      for (let i = 1; i <= 6; i++) seatValues.push([sc3Id, `${row}${i}`, 'VIP']);
    });

    const sc4Id = screenIds[3].id;
    for (let i = 1; i <= 10; i++) seatValues.push([sc4Id, `A${i}`, 'REGULAR']);
    for (let i = 1; i <= 10; i++) seatValues.push([sc4Id, `B${i}`, 'REGULAR']);
    for (let i = 1; i <= 10; i++) seatValues.push([sc4Id, `C${i}`, 'PREMIUM']);
    for (let i = 1; i <= 10; i++) seatValues.push([sc4Id, `D${i}`, 'VIP']);

    await connection.query(
      'INSERT INTO seats (screen_id, seat_number, seat_type) VALUES ?', 
      [seatValues]
    );

    await connection.commit();

    res.json({ 
      success: true, 
      message: '✅ Cleared old data & created 4 unique screens (20, 36, 12, 40 seats)!',
      theaterId
    });
  } catch (err) {
    await connection.rollback();
    res.status(500).json({ success: false, message: err.message });
  } finally {
    connection.release();
  }
});

// =========================================================================
// 3. SECURITY GUARD QR ENTRY VERIFICATION ENDPOINT
// =========================================================================

app.post('/api/security/verify-ticket', async (req, res) => {
  try {
    const { ticket_id } = req.body;

    if (!ticket_id) {
      return res.status(400).json({ success: false, message: 'Ticket ID is required' });
    }

    const query = `
      SELECT t.ticket_id, t.seats_list, t.user_email, t.user_mobile, t.is_entry_used, 
             m.title as movie_title, 
             DATE_FORMAT(s.show_date, '%Y-%m-%d') as show_date, 
             s.start_time, sc.screen_name, th.name as theater_name
      FROM tickets t
      JOIN shows s ON t.show_id = s.show_id
      JOIN movies m ON s.movie_id = m.movie_id
      JOIN screens sc ON s.screen_id = sc.screen_id
      JOIN theaters th ON sc.theater_id = th.theater_id
      WHERE t.ticket_id = ?
    `;

    const [rows] = await pool.query(query, [ticket_id]);

    if (rows.length === 0) {
      return res.status(404).json({
        valid: false,
        status: 'INVALID',
        message: '❌ INVALID TICKET! Ticket ID not found in database.'
      });
    }

    const ticket = rows[0];

    if (ticket.is_entry_used) {
      return res.status(400).json({
        valid: false,
        status: 'ALREADY_USED',
        message: '⚠️ TICKET ALREADY USED! Entry Denied.',
        ticket
      });
    }

    await pool.query('UPDATE tickets SET is_entry_used = TRUE WHERE ticket_id = ?', [ticket_id]);

    return res.json({
      valid: true,
      status: 'VERIFIED',
      message: '✅ ACCESS GRANTED! Ticket verified successfully.',
      ticket: {
        ...ticket,
        is_entry_used: true
      }
    });
  } catch (err) {
    res.status(500).json({ success: false, message: err.message });
  }
});

app.get('/', (req, res) => {
  res.json({
    status: 'Operational',
    service: 'Cinema Ticket Booking System API',
    timestamp: new Date()
  });
});

const PORT = process.env.PORT || 8080;
app.listen(PORT, () => {
  console.log(`🚀 API Server running on port ${PORT}`);
});