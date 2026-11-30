const express = require("express");
const http = require("http");
const fs = require("fs");
const path = require("path");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
});

app.use(express.json());
app.use(express.urlencoded({ extended: true }));

const PENDING_FILE = path.join(__dirname, "pending.json");

function loadPending() {
  try {
    if (!fs.existsSync(PENDING_FILE)) return {};
    const raw = fs.readFileSync(PENDING_FILE, "utf8");
    return JSON.parse(raw || "{}");
  } catch (err) {
    console.error("Failed to read pending.json:", err.message);
    return {};
  }
}

function savePending(data) {
  try {
    fs.writeFileSync(PENDING_FILE, JSON.stringify(data, null, 2), "utf8");
  } catch (err) {
    console.error("Failed to write pending.json:", err.message);
  }
}

// uid -> socket.id (في الذاكرة لأن الاتصال اللحظي مرتبط بالجلسة الحالية)
const onlineUsers = new Map();

// uid -> array of notifications (محفوظ في pending.json)
let pendingNotifications = loadPending();

function queueOfflineNotification(receiverUid, payload) {
  const uid = String(receiverUid);
  if (!Array.isArray(pendingNotifications[uid])) {
    pendingNotifications[uid] = [];
  }
  pendingNotifications[uid].push(payload);
  savePending(pendingNotifications);
}

function flushOfflineNotifications(uid, socket) {
  const userId = String(uid);
  const queued = pendingNotifications[userId];
  if (Array.isArray(queued) && queued.length > 0) {
    socket.emit("offline_notifications", queued);
    delete pendingNotifications[userId];
    savePending(pendingNotifications);
  }
}

app.get("/", (req, res) => {
  res.json({
    ok: true,
    message: "Chat Notification Server is running",
    onlineCount: onlineUsers.size,
  });
});

app.post("/send-message", (req, res) => {
  const { senderUid, receiverUid, senderName, message } = req.body;

  if (!receiverUid || !message) {
    return res.status(400).json({
      ok: false,
      error: "receiverUid and message are required",
    });
  }

  app.get("/poll", (req, res) => {
  const uid = String(req.query.uid || "").trim();
  if (!uid) {
    return res.json({ ok: true, notifications: [] });
  }

  const queue = pendingNotifications[uid] || [];
  pendingNotifications[uid] = [];
  savePending();

  return res.json({ ok: true, notifications: queue });
});
  
  
  const payload = {
    id: Date.now().toString(),
    senderUid: String(senderUid || ""),
    receiverUid: String(receiverUid),
    senderName: String(senderName || "مستخدم"),
    message: String(message),
    createdAt: new Date().toISOString(),
  };

  const receiverSocketId = onlineUsers.get(String(receiverUid));

  if (receiverSocketId) {
    io.to(receiverSocketId).emit("new_message", payload);
    return res.json({ ok: true, delivered: "realtime", payload });
  }

  queueOfflineNotification(receiverUid, payload);
  return res.json({ ok: true, delivered: "queued_offline", payload });
});

io.on("connection", (socket) => {
  socket.on("register_user", (uid) => {
    if (!uid) return;
    const userId = String(uid);
    onlineUsers.set(userId, socket.id);
    socket.data.uid = userId;
    flushOfflineNotifications(userId, socket);
  });

  socket.on("send_message", (data, ack) => {
    const { senderUid, receiverUid, senderName, message } = data || {};
    if (!receiverUid || !message) {
      if (ack) ack({ ok: false, error: "missing receiverUid or message" });
      return;
    }

    const payload = {
      id: Date.now().toString(),
      senderUid: String(senderUid || socket.data.uid || ""),
      receiverUid: String(receiverUid),
      senderName: String(senderName || "مستخدم"),
      message: String(message),
      createdAt: new Date().toISOString(),
    };

    const receiverSocketId = onlineUsers.get(String(receiverUid));

    if (receiverSocketId) {
      io.to(receiverSocketId).emit("new_message", payload);
      if (ack) ack({ ok: true, delivered: "realtime", payload });
    } else {
      queueOfflineNotification(receiverUid, payload);
      if (ack) ack({ ok: true, delivered: "queued_offline", payload });
    }
  });

  socket.on("disconnect", () => {
    const userId = socket.data.uid;
    if (userId && onlineUsers.get(userId) === socket.id) {
      onlineUsers.delete(userId);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});
