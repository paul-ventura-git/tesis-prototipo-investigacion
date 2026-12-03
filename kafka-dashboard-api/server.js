
const express = require('express');
const cors = require('cors');

// ================= CONFIG =================

const CONFIG = {
    PORT: 80,
    MAX_MESSAGES: 5000,
    API_ROUTE: '/api/kafka'
};

// ================= INIT =================

const app = express();

app.use(cors());

app.use(express.json({
    limit: '5mb'
}));

// ================= STATE =================

// Almacenamiento temporal en memoria
let messages = [];

// ================= POST =================
// Recibir lotes enviados por los consumidores

app.post(CONFIG.API_ROUTE, (req, res) => {

    try {

        const batch = req.body;

        // Validar que se reciba un array
        if (!Array.isArray(batch)) {
            return res.status(400).json({
                success: false,
                message: 'Expected an array of messages'
            });
        }

        // Validar estructura básica de los mensajes
        if (!batch.every(item =>
            item !== null &&
            typeof item === 'object' &&
            !Array.isArray(item)
        )) {
            return res.status(400).json({
                success: false,
                message: 'Invalid message structure'
            });
        }

        // Agregar mensajes al almacenamiento
        messages.push(...batch);

        // Conservar únicamente los últimos N mensajes
        if (messages.length > CONFIG.MAX_MESSAGES) {
            messages = messages.slice(-CONFIG.MAX_MESSAGES);
        }

        console.log(
            `📥 Received ${batch.length} messages | Total: ${messages.length}`
        );

        return res.status(200).json({
            success: true,
            message: 'Batch received successfully',
            received: batch.length,
            totalMessages: messages.length,
            timestamp: new Date().toISOString()
        });

    } catch (error) {

        console.error('POST Error:', error);

        return res.status(500).json({
            success: false,
            message: 'Internal server error'
        });

    }

});

// ================= GET =================
// Consultar mensajes desde index.html

app.get(CONFIG.API_ROUTE, (req, res) => {

    try {

        return res.status(200).json({
            success: true,
            totalMessages: messages.length,
            data: messages
        });

    } catch (error) {

        console.error('GET Error:', error);

        return res.status(500).json({
            success: false,
            message: 'Internal server error'
        });

    }

});

// ================= ERROR HANDLER =================

app.use((err, req, res, next) => {

    console.error('Server Error:', err.message);

    if (err instanceof SyntaxError && err.status === 400) {
        return res.status(400).json({
            success: false,
            message: 'Invalid JSON'
        });
    }

    return res.status(500).json({
        success: false,
        message: 'Internal server error'
    });

});

// ================= START SERVER =================

app.listen(CONFIG.PORT, '127.0.0.1', () => {

    console.log('======================================');
    console.log('🚀 Kafka Dashboard API started');
    console.log(`🌐 Server: http://localhost:${CONFIG.PORT}`);
    console.log(`📥 POST: ${CONFIG.API_ROUTE}`);
    console.log(`📤 GET:  ${CONFIG.API_ROUTE}`);
    console.log(`💾 Max messages: ${CONFIG.MAX_MESSAGES}`);
    console.log('======================================');

});
