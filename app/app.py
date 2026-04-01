from flask import Flask, render_template, request, jsonify
from flask_socketio import SocketIO
from flask_sqlalchemy import SQLAlchemy
import threading, requests, time
import os

app = Flask(__name__)
app.config['SECRET_KEY'] = 'supersecretkey'
app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:///database.db'
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False

db = SQLAlchemy(app)
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='eventlet')

TBEAM_IP = os.environ.get("TBEAM_IP", "192.168.2.23")  # configurable por Docker env

# --------------------
# Modelos de base de datos
# --------------------
class Message(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    text = db.Column(db.String(500))
    timestamp = db.Column(db.Float)
    node = db.Column(db.String(50), nullable=True)

with app.app_context():
    db.create_all()

# --------------------
# Estado de la batería
# --------------------
battery_info = {"voltage": 0.0, "percent": 0}

# --------------------
# Hilo para recibir estado y mensajes de T-Beam
# --------------------
def fetch_status():
    last_msg_id = None
    while True:
        try:
            resp = requests.get(f"http://{TBEAM_IP}/json/report", timeout=5)
            data = resp.json()

            # Batería
            battery_info["voltage"] = data.get("batteryVoltage", 0.0)
            battery_info["percent"] = data.get("batteryPercent", 0)

            socketio.emit('battery_update', battery_info)

            # Mensajes
            last_msg = data.get("lastMessage")
            if last_msg and last_msg != last_msg_id:
                last_msg_id = last_msg
                # Guardar en DB
                msg = Message(text=last_msg, timestamp=time.time(), node=data.get("lastNode"))
                db.session.add(msg)
                db.session.commit()
                # Emitir a clientes
                socketio.emit('new_message', {"text": msg.text, "node": msg.node})
        except:
            pass
        time.sleep(1)

threading.Thread(target=fetch_status, daemon=True).start()

# --------------------
# Rutas
# --------------------
@app.route("/")
def index():
    last_msgs = Message.query.order_by(Message.timestamp.desc()).limit(50).all()
    return render_template("index.html", messages=last_msgs, battery=battery_info)

@app.route("/status")
def get_status():
    last_msgs = Message.query.order_by(Message.timestamp.desc()).limit(50).all()
    msgs = [{"text": m.text, "node": m.node} for m in last_msgs]
    return jsonify({"messages": msgs, "battery": battery_info})

@socketio.on('send_message')
def handle_send_message(data):
    msg_text = data.get('msg')
    dest = data.get('dest', None)
    if not msg_text:
        return
    payload = {"text": msg_text, "dest": dest}
    try:
        requests.post(f"http://{TBEAM_IP}:5555/send", json=payload, timeout=5)
    except:
        pass

if __name__ == "__main__":
    socketio.run(app, host="0.0.0.0", port=5000)