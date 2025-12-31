// ---------------------------------- IMPORTS ----------------------------------
const osc = require('osc');
const express = require('express');
const bodyParser = require('body-parser');
const http = require('http');
const socketIo = require('socket.io');
const { ReadlineParser } = require('@serialport/parser-readline');
const readline = require('readline');
const { SerialPort } = require('serialport');
const os = require('os');
const sqlite3 = require('sqlite3').verbose();
const { parse } = require('json2csv');
const path = require('path');
const chalk = require('chalk');
const fs = require('fs');
require('dotenv').config();

// ---------------------------------- LOAD CONFIG FROM JSON ----------------------------------
let config = { player1: '', player2: '', baudRate: 9600, gameDuration: 60 };
try {
    const configFile = fs.readFileSync('./config.json', 'utf8');
    config = JSON.parse(configFile);
    console.log(chalk.green('✓ Loaded config.json successfully'));
    console.log(chalk.cyan('  Configured ports:'));
    console.log(chalk.cyan(`    Player 1 -> ${config.player1}`));
    console.log(chalk.cyan(`    Player 2 -> ${config.player2}`));
    console.log(chalk.cyan(`    Game Duration -> ${config.gameDuration} seconds`));
} catch (err) {
    console.error(chalk.red('Failed to load config.json:'), err.message);
    console.log(chalk.yellow('Using default auto-detection mode...'));
}

// ---------------------------------- INITIALIZATION ----------------------------------
const app = express();
const port = 3000;
const BAUDRATE = config.baudRate || 115200;
let RECONNECT_INTERVAL = 1000;

// Support for multiple USB devices (filters out empty ports)
let portNames = [config.player1, config.player2].filter(p => p); // Get port names from config
const NUM_USB_DEVICES = portNames.length; // Dynamic based on config (1 or 2)
let serialPorts = [];      // Array to hold serial port instances
let parsers = [];          // Array to hold parser instances
let sendingData = false;

// Create and open OSC client
const udpPort = new osc.UDPPort({
    localAddress: "0.0.0.0",
    localPort: 57121,
    remoteAddress: "127.0.0.1",
    remotePort: 7000
});
udpPort.open();
// ---------------------------------- SERIAL PORT FUNCTIONS ----------------------------------
// Supported USB device manufacturers/identifiers
const SUPPORTED_DEVICES = ['Silicon Labs', 'CH9102', 'wch.cn', 'USB-Enhanced-SERIAL', 'Arduino'];

// Function to find all supported USB serial ports
function findAllSiliconLabsPorts() {
    return new Promise((resolve, reject) => {
        SerialPort.list().then(ports => {
            console.log(chalk.cyan(`\n---------- Available Serial Ports ----------`));
            ports.forEach(port => {
                console.log(`Port: ${port.path}, Manufacturer: ${port.manufacturer || 'Unknown'}, Serial: ${port.serialNumber || 'Unknown'}`);
            });
            console.log(chalk.cyan(`---------------------------------------------\n`));

            // Filter ports that match any of the supported device types
            const matchingPorts = ports.filter(port => {
                const manufacturer = port.manufacturer || '';
                const path = port.path || '';
                return SUPPORTED_DEVICES.some(device =>
                    manufacturer.includes(device) || path.includes(device)
                );
            });

            console.log(chalk.yellow(`Found ${matchingPorts.length} supported USB port(s):`), matchingPorts.map(p => p.path));

            if (matchingPorts.length === 0) {
                reject(new Error(`No supported USB ports found. Looking for: ${SUPPORTED_DEVICES.join(', ')}`));
                return;
            }

            if (matchingPorts.length < NUM_USB_DEVICES) {
                console.warn(chalk.yellow(`Warning: Expected ${NUM_USB_DEVICES} USB devices but only found ${matchingPorts.length}`));
            }

            // Return all matching port paths
            resolve(matchingPorts.map(p => p.path));
        }).catch(err => {
            reject(err);
        });
    });
}

// Legacy function for backward compatibility (finds single port by instance ID)
function findPortName(instanceId) {
    return new Promise((resolve, reject) => {
        SerialPort.list().then(ports => {
            const matchingPorts = ports.filter(port => {
                const manufacturer = port.manufacturer || '';
                return SUPPORTED_DEVICES.some(device => manufacturer.includes(device));
            });

            if (matchingPorts.length === 0) {
                reject(new Error(`No supported USB ports found for instance ${instanceId}.`));
                return;
            }

            const portIndex = parseInt(instanceId) - 1;
            if (portIndex < 0 || portIndex >= matchingPorts.length) {
                reject(new Error(`No port available for instance ${instanceId}. Found ${matchingPorts.length} ports.`));
                return;
            }

            const selectedPort = matchingPorts[portIndex];
            resolve(selectedPort.path);
        }).catch(err => {
            reject(err);
        });
    });
}

// Note: USB devices are now configured via config.json
// Auto-detection is only used as fallback if config.json is empty

// Function to initialize a single serial port by index
function initializeSerialPortByIndex(index) {
    const currentPortName = portNames[index];

    if (!currentPortName) {
        console.error(chalk.red(`No port name available for device ${index + 1}`));
        return;
    }

    try {
        const newSerialPort = new SerialPort({ path: currentPortName, baudRate: BAUDRATE }, (err) => {
            if (err) {
                if (!err.message.includes('"path" is not defined:')) {
                    console.error(chalk.red(`Error opening port ${index + 1} (${currentPortName}):`), err.message);
                    setTimeout(() => initializeSerialPortByIndex(index), RECONNECT_INTERVAL);
                }
            } else {
                console.log(chalk.green(`✓ Serial port ${index + 1} (${currentPortName}) opened successfully`));
                serialPorts[index] = newSerialPort;
                setupParserForPort(index);

                setImmediate(() => {
                    newSerialPort.write('F', (err) => {
                        if (err) {
                            console.error(`Error writing to port ${index + 1}:`, err.message);
                        } else {
                            console.log(`Sent "F" to serial port ${index + 1}`);
                        }
                    });
                });

                // Check if all ports are connected
                checkAllPortsConnected();
            }
        });

        newSerialPort.on('close', () => {
            console.warn(chalk.yellow(`Serial port ${index + 1} (${currentPortName}) closed. Attempting to reconnect...`));
            serialPorts[index] = null;
            setTimeout(() => initializeSerialPortByIndex(index), RECONNECT_INTERVAL);
        });

        newSerialPort.on('error', (err) => {
            console.error(chalk.red(`Serial port ${index + 1} error:`), err.message);
        });

    } catch (error) {
        if (!error.message.includes('"path" is not defined:')) {
            console.error(chalk.red(`Failed to initialize serial port ${index + 1}:`), error.message);
        }
        setTimeout(() => initializeSerialPortByIndex(index), RECONNECT_INTERVAL);
    }
}

// Function to initialize all serial ports
function initializeAllSerialPorts() {
    console.log(chalk.cyan(`\nInitializing ${portNames.length} serial port(s)...`));

    for (let i = 0; i < portNames.length; i++) {
        initializeSerialPortByIndex(i);
    }
}

// Check if all ports are connected and ready
function checkAllPortsConnected() {
    const connectedCount = serialPorts.filter(p => p && p.isOpen).length;
    console.log(chalk.cyan(`Connected ports: ${connectedCount}/${portNames.length}`));

    if (connectedCount === portNames.length) {
        console.log(chalk.green.bold(`\n✓ All ${portNames.length} USB devices connected successfully!\n`));
        handleInput(); // Start handling input after all ports are connected
    }
}



let latestData = '0:0:0:0'; // Initial data to send continuously
let dataReceived = false; // Flag to indicate if data was received

// Store latest data from each device
let latestDataPerDevice = [];

// Track which devices have sent 'S' to start the game
let deviceStartSignals = [false, false]; // [player1, player2]
let gameStartPending = false; // Flag to prevent multiple game starts

// Setup parser for a specific port index
function setupParserForPort(index) {
    console.log(chalk.blue(`Setting up parser for device ${index + 1}...`));

    const currentPort = serialPorts[index];
    if (!currentPort) {
        console.error(chalk.red(`No serial port available for device ${index + 1}`));
        return;
    }

    const newParser = currentPort.pipe(new ReadlineParser({ delimiter: '\n' }));
    parsers[index] = newParser;

    // When data is received from this parser
    newParser.on('data', (data) => {
        const trimmedData = data.trim();
        console.log(chalk.cyan(`[Player ${index + 1}]`), 'Data received:', trimmedData);

        // Check if USB device sent 's' or 'S' to start the game
        if (trimmedData.toLowerCase() === 's') {
            deviceStartSignals[index] = true;
            console.log(chalk.green(`Player ${index + 1} sent start signal "S"`));

            // Check if BOTH devices have sent 'S' (or only 1 device configured)
            const configuredDevices = portNames.length;
            const readyDevices = deviceStartSignals.filter((v, i) => i < configuredDevices && v === true).length;

            console.log(chalk.cyan(`  Ready: ${readyDevices}/${configuredDevices} devices`));

            if (readyDevices >= configuredDevices && !gameStartPending) {
                gameStartPending = true;
                console.log(chalk.green.bold('All devices ready - triggering game start!'));

                // Wait 2 seconds then emit game start signal
                setTimeout(() => {
                    io.emit('gameStartSignal', true);
                    console.log(chalk.green('Emitted gameStartSignal after 2 second delay'));

                    // Reset signals for next game
                    deviceStartSignals = [false, false];
                    gameStartPending = false;
                }, 2000);
            }
            return; // Don't process 's' as game data
        }

        latestDataPerDevice[index] = trimmedData; // Store data per device
        latestData = trimmedData; // Update global latest data
        dataReceived = true;

        // Send OSC message with device identifier
        sendOSCMessage('/cycles/data', trimmedData);
        sendOSCMessage(`/cycles/data/device${index + 1}`, trimmedData); // Device-specific channel

        // Emit to display via Socket.IO
        if (index === 0) {
            io.emit('player1Data', trimmedData); // Player 1 data
        } else if (index === 1) {
            io.emit('player2Data', trimmedData); // Player 2 data
        }
        io.emit('cycleData', trimmedData); // Combined data
    });

    newParser.on('error', (err) => {
        console.error(chalk.red(`Error on parser for device ${index + 1}:`), err);
    });
}

// Function to continuously send the latest data (or 0:0:0:0 by default)
function sendContinuousData() {
    setInterval(() => {
        if (!dataReceived) {
            sendOSCMessage('/cycles/data', '0:0:0:0'); // Send default if no new data
        }
        dataReceived = false; // Reset flag to check for new data in the next cycle
    }, 1000); // Send data every second (adjust interval as needed)
}

//sendContinuousData();

// Function to start sending data on ALL connected ports
function startSendingData() {
    if (!sendingData) {
        sendingData = true;

        // Send 's' to all connected serial ports
        serialPorts.forEach((port, index) => {
            if (port && port.isOpen) {
                port.write('s', (err) => {
                    if (err) {
                        console.error(chalk.red(`Error sending 's' to device ${index + 1}:`), err.message);
                    } else {
                        console.log(chalk.green(`Sent 's' to device ${index + 1}`));
                    }
                });
            }
        });

        console.log(chalk.green('Started receiving data from all devices.'));
    } else {
        console.warn('Data is already being received.');
    }
}

// Function to stop sending data on ALL connected ports
function stopSendingData() {
    sendingData = false;

    // Send 'F' to all connected serial ports
    serialPorts.forEach((port, index) => {
        if (port && port.isOpen) {
            port.write('F', (err) => {
                if (err) {
                    console.error(chalk.red(`Error sending 'F' to device ${index + 1}:`), err.message);
                } else {
                    console.log(chalk.yellow(`Sent 'F' to device ${index + 1}`));
                }
            });
        }
    });

    console.log(chalk.yellow('Stopped receiving data from all devices.'));
}

// Function to handle console input
function handleInput() {
    const rl = readline.createInterface({
        input: process.stdin,
        output: process.stdout
    });

    rl.question('Enter "s" to start, "f" to stop: ', (input) => {
        if (input.toLowerCase() === 's') {
            startSendingData();
        } else if (input.toLowerCase() === 'f') {
            stopSendingData();
        } else {
            console.error('Invalid input. Try again.');
            handleInput(); // Call handleInput again for invalid input
        }
        rl.close(); // Close the readline interface
    });
}

// ---------------------------------- DATABASE CONFIGURATION ----------------------------------
const db = new sqlite3.Database('./database.db', err => {
    if (err) {
        console.error('Error opening database:', err.message);
    } else {
        console.log('Connected to the SQLite database.');
        createTables();
    }
});

// Create tables if they don't exist
function createTables() {
    const query = `
    CREATE TABLE IF NOT EXISTS user_data (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      player1 TEXT,
      player2 TEXT,
      totalPedalCount TEXT,
      date_created TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )`;

    db.run(query, err => {
        if (err) {
            console.error('Error creating user_data table:', err.message);
        } else {
            console.log('user_data table created successfully.');
        }
    });
}
// ---------------------------------- SOCKET.IO FUNCTIONS ----------------------------------

const server = http.createServer(app);
const io = socketIo(server);

// Handle new client connections and define event listeners
io.on('connection', (socket) => {
    console.log('New client connected');

    // Event listener for player data
    // socket.on('playerData', handlePlayerData);
    
    // socket.on('targetValue', (data) => {
    //     handleGameEvent('gameTarget', 'Target', data);
    // });

    // Event listener for game start
    socket.on('gameStart', (data) => {
        handleGameEvent('gameStart', 'Start', true);
    });

    // Event listener for game restart
    socket.on('gameRestart', (data) => {
    isSending = false;
    handleGameEvent('gameRestart', 'Restart', true);
    stopSendingData();
    io.emit('restartApp', true); // Notify all clients to restart
    console.log('Emitted restartApp event to all clients');
});
    // NOTE: oldStart and newStart removed - game is controlled entirely by USB signals
    // Game starts when BOTH USB devices send 'S'
    // Game ends when timer finishes, then 'F' is sent to USB devices

    // Event listener for game end (timer finished)
    socket.on('gameEnd', (data) => {
        console.log(chalk.yellow("Game ended - Timer finished!"));
        console.log(chalk.cyan(`  Player 1 score: ${data.player1}`));
        console.log(chalk.cyan(`  Player 2 score: ${data.player2}`));
        console.log("Sending 'F' to ALL USB devices to stop data");
        stopSendingData(); // Send 'F' to BOTH USB devices

        // Send game end via OSC
        sendOSCMessage('/gameEnd', JSON.stringify(data));
    });

    // Event listener for client disconnection
    socket.on('disconnect', () => {
        console.log('Client disconnected');
    });
});

// ---------------------------------- EVENT HANDLER FUNCTIONS ----------------------------------

// Handle player data
function handlePlayerData(data) {
    console.log('Received player data:', data);
    const wrappedData = { players: data }; // Wrap the data in an object
    sendOSCMessage("/players/data", JSON.stringify(wrappedData));// Send data as a JSON string
}

// Handle game start/restart events
function handleGameEvent(eventName, eventLabel, data) {
    sendOSCMessage(`/${eventName}`, data);
    console.log(`${eventLabel} received from Client:`, data);
}

// ---------------------------------- OSC FUNCTIONS ----------------------------------

// Store callbacks for specific OSC addresses
const addressHandlers = {};
// Register a callback function (delegate) for a specific OSC address
function registerAddressHandler(address, callback) {
    addressHandlers[address] = callback;
}
// Send OSC messages (with dynamic value handling)
function sendOSCMessage(address, value) {
    const message = createDynamicOSCMessage(address, value);
    udpPort.send(message, udpPort.options.remoteAddress, udpPort.options.remotePort);
    // console.warn(`Message sent now..`);
}
// Handle incoming OSC messages dynamically based on address and value type
udpPort.on("message", (oscMsg) => {
    const address = oscMsg.address;
    const value = oscMsg.args[0].value;

    if (addressHandlers[address]) {
        addressHandlers[address](value);
    } else {
        console.log(`No handler registered for address: ${address}`);
    }
});
// Function to create dynamic OSC message based on the data type
function createDynamicOSCMessage(address, value) {
    let type = '';
    let parsedValue = value;

    if (typeof value === 'string') {
        type = 's'; // string
    } else if (typeof value === 'number') {
        if (Number.isInteger(value)) {
            type = 'i'; // integer
        } else {
            type = 'f'; // float
        }
    } else if (typeof value === 'boolean') {
        type = 'T'; // boolean true or false
        parsedValue = value ? 1 : 0;
    } else if (typeof value === 'object') {
        type = 's'; // JSON object serialized as string
        parsedValue = JSON.stringify(value);
    } else {
        throw new Error('Unsupported data type');
    }

    // console.log(`Type: ${type}, Value: ${parsedValue}`);
    return {
        address: address,
        args: [{ type: type, value: parsedValue }]
    };
}
// Handle incoming OSC messages
udpPort.on("message", (oscMsg) => {
    console.log("Received OSC message:", oscMsg);

    switch (oscMsg.address) {
        
        case '/hello':
            console.log(oscMsg.args[0]);
            handleInputMessage(oscMsg.args[0]);
            break;

        case '/sendInput':
            handleInputMessage(oscMsg.args[0]);
            break;

        case '/sendRestart':
            handleRestartMessage();
            break;

        case '/userGameData':
            handleUserGameData(oscMsg);
            break;

        default:
            console.log('Unknown OSC address:', oscMsg.address);
    }
});

// ---------------------------------- OSC MESSAGE HANDLERS ------------------------+----------

// Handle '/sendInput' message
function handleInputMessage(inputValue) {
    console.log('Received Message:', inputValue);

    if (inputValue === 's') {
        console.log('Started sending data.');
        isSending = true; // Set flag to true
       // dummyDataStart();
        startSendingData(); // Send 's' to Serial board
    } else if (inputValue === 'f') {
        console.log('Stopped sending data.');
        isSending = false; // Set flag to false
        stopSendingData(); // Send 'F' to Serial board
    }
}
// Handle '/sendRestart' message
function handleRestartMessage() {
    console.log('Received restart message');
    io.emit('restartApp', true);
    console.log('Emitting restartApp event to all clients');
}
// Handle '/userGameData' message and store in database
function handleUserGameData(oscMessage) {     
    if (oscMessage.args && oscMessage.args.length >= 2) {
        let player1Name = oscMessage.args[0];
        let player2Name = oscMessage.args[1];
        let totalPedalCount = oscMessage.args[2];
    console.log("Extracted userData:", { player1Name, player2Name});

        // Insert data into the SQLite database
        insertUserData(player1Name, player2Name, totalPedalCount);
    } else {
        console.log("Invalid number of arguments received in OSC message.");
    }
}

// ---------------------------------- DATABASE INSERTION ----------------------------------
// Insert user data into the database
function insertUserData(player1, player2, totalPedalCount) {
    const query = `
        INSERT INTO user_data (player1, player2, totalPedalCount) 
        VALUES (?, ?, ?)
    `;

    db.run(query, [player1, player2, totalPedalCount], function (err) {
        if (err) {
            console.error('Error inserting user data:', err.message);
        } else {
            console.log(`Inserted user data with row ID: ${this.lastID}`);
        }
    });
}
// ---------------------------------- CONSTANTS ----------------------------------

// Constants for rotation count range
const MIN_ROTATIONS_PER_SECOND = 10;
const MAX_ROTATIONS_PER_SECOND = 70;

// Constants for time intervals
const DEFAULT_SEND_INTERVAL = 3000/10; // 100ms interval for fixed player updates
const ROTATION_UPDATE_INTERVAL = 3000; // 1 second update interval

// Ratio thresholds
const ROTATION_RATIO_THRESHOLD = 0.5; // 70% chance for a player to get 1
const ZERO_PLAYERS_COUNT = 0; // Number of players to always have 0 rotations

// ---------------------------------- DUMMY DATA GENERATOR ----------------------------------
let isSending = false; // Control variable to manage sending status
let numPlayers = 6;    // Total number of players (assumed to be 2 players for pairs)
let zeroPlayers = new Set(); // To hold indices of players who will always have a value of 0
let lastValueWasOne = false;  // Flag to track the last generated value

let pedalCounts = new Array(numPlayers).fill(0);  // Pedal count for each player
let lastValues = new Array(numPlayers).fill(0);   // Track the last value for each player (for transition detection)
let totalPedalCounts = new Array(numPlayers).fill(0);  // Total pedal count for distance calculation
let rotationCounts = new Array(numPlayers).fill(0);  // Track rotations for each player
let speedPerPlayer = new Array(numPlayers).fill(0);  // Speed for each player (pedals per second)
let distancePerPlayer = new Array(numPlayers).fill(0);  // Distance traveled by each player (km)

const wheelCircumference = 0.47;  // This represents the distance covered by one pedal (in meters)

// Function to set the number of players
function setNumberOfPlayers(number) {
    numPlayers = number;
    rotationCounts = new Array(numPlayers).fill(0); // Initialize rotation counts array

    zeroPlayers.clear();
    while (zeroPlayers.size < ZERO_PLAYERS_COUNT) {
        const randomIndex = Math.floor(Math.random() * numPlayers);
        zeroPlayers.add(randomIndex);
    }
}
function generateAlternatingValue(playerIndex) {
    if (lastValueWasOne[playerIndex]) {
        lastValueWasOne[playerIndex] = false;
        return 0;  // If the last value was 1, return 0
    } else {
        lastValueWasOne[playerIndex] = true;
        return 1;  // If the last value was 0, return 1
    }
}

// Function to generate pairs or random values for each player individually
function generateValueWithRatio() {
    const playerValues = [];

    for (let i = 0; i < numPlayers; i++) {
        const isPairMode = Math.random() < ROTATION_RATIO_THRESHOLD; // 50% chance to generate in "pair mode"
        
        if (isPairMode) {
            // Generate alternating values for each player independently
            playerValues.push(generateAlternatingValue(i));
        } else {
            // Generate random identical values for each player (either 0 or 1)
            const randomValue = Math.random() < 0.5 ? 0 : 1;
            playerValues.push(randomValue);
        }
    }

    return playerValues;
}

// Function to process input and count rotations for each player
function processInput(playerValues) {
    for (let i = 0; i < numPlayers; i++) {
        if (playerValues[i] === 1) {
            rotationCounts[i]++;
        }
    }
}

// Function to send player data
function sendPlayerData() {
    if (!isSending) return; // Only send data if isSending is true

    const playerValues = [];

    // Generate values once and apply to all players
    const generatedValues = generateValueWithRatio();

    for (let i = 0; i < numPlayers; i++) {
        if (zeroPlayers.has(i)) {
            playerValues.push(0); // If player is in zeroPlayers, their value is always 0
        } else {
            playerValues.push(generatedValues[i % 2]); // Apply the generated values in pair
        }
    }

    // Log the generated player values for visualization
    // console.log(playerValues.join(':'));
    const data = playerValues.join(':');

    // Process the input to count rotations
    processInput(playerValues);
    console.warn(data);

    // Send OSC message with player data
    sendOSCMessage('/cycles/data', data);

    // Detect pedal counts based on value transitions (1 -> 0)
    detectPedalCounts(playerValues);  

    // Call sendPlayerData again after a fixed interval
    setTimeout(sendPlayerData, DEFAULT_SEND_INTERVAL);
}

function setRandomRotationCount() {
    if (!isSending) return;

    // Randomly set the number of rotations per second between MIN and MAX
    currentRotationCount = Math.floor(Math.random() * (MAX_ROTATIONS_PER_SECOND - MIN_ROTATIONS_PER_SECOND + 1)) + MIN_ROTATIONS_PER_SECOND;
    currentInterval = 1000 / currentRotationCount; // Adjust the interval accordingly

    console.log("Rotation Count Set to:", currentRotationCount, "Interval:", currentInterval, "ms");
}
// Function to update the rotation count and interval every second
function updateRotationPerSecond() {
    setRandomRotationCount();
    setTimeout(updateRotationPerSecond, ROTATION_UPDATE_INTERVAL); // Update every second
}

setNumberOfPlayers(numPlayers); // Set the initial number of players
updateRotationPerSecond(); // Start updating the rotation count every second

function dummyDataStart(){
    isSending = true;
    startCalculations();
    sendPlayerData();
}
 //dummyDataStart();
// --------------------------- CALCULATE SPEED, DISTANCE --------------------------
// Function to detect pedal counts for each player based on value transitions (1 -> 0)
function detectPedalCounts(playerValues) {
    for (let i = 0; i < numPlayers; i++) {
        // If current value is 0 and last value was 1, count as a pedal
        if (lastValues[i] === 1 && playerValues[i] === 0) {
            pedalCounts[i]++;
            totalPedalCounts[i]++;
        }
        // Update the last value for the next check
        lastValues[i] = playerValues[i];
    } 
}

// Function to calculate speed (in km/h) for each player based on pedals per second
function calculateSpeed(intervalInSeconds) {
    for (let i = 0; i < numPlayers; i++) {
        // Speed in km/h: (pedals per second * pedalFactor (meters per pedal) * 3600 seconds per hour) / 1000 (to convert to km)
        let pedalsPerSecond = pedalCounts[i] / intervalInSeconds;
        speedPerPlayer[i] = (pedalsPerSecond * wheelCircumference * 3600) / 1000;

        // Reset pedal count after calculation for the next interval
        pedalCounts[i] = 0;
    }
    console.log("Speed (km/h):", speedPerPlayer);
}

// Function to calculate distance traveled (in kilometers) for each player
function calculateDistance() {
    for (let i = 0; i < numPlayers; i++) {
        // Distance in km: (total pedal count * wheelCircumference (meters per pedal)) / 1000 (to convert to km)
        let distance = (totalPedalCounts[i] * wheelCircumference) / 1000;
        // Store the formatted distance with two decimal places
        distancePerPlayer[i] = distance.toFixed(2);
    }
    console.log("Distance (km):", distancePerPlayer);
}



// Start calculating speed and distance at regular intervals
function startCalculations() {
    setInterval(() => {
        // console.log("Pedal counts (current cycle):", pedalCounts);
        // console.log("Total pedal counts (cumulative):", totalPedalCounts); 
        calculateSpeed(1);  // Calculate speed every 1 second
        calculateDistance();  // Update distance regularly
    }, 1000);  // Calculate every second
}

// ---------------------------------- ROUTES ----------------------------------

// Redirect root to display page (no control page needed - USB controls everything)
app.get('/', (req, res) => {
    res.redirect('/display');
});
// Serve the settings page
app.get('/settings', (req, res) => {
    res.sendFile(__dirname + '/public/settings.html');
});
// Serve the LED display page (504x168)
app.get('/display', (req, res) => {
    res.sendFile(__dirname + '/public/display.html');
});
// Serve static files (but index.html won't be served as default now)
app.use(express.static('public', { index: false }));
// API to get game config (for display)
app.get('/api/config', (req, res) => {
    res.json({
        gameDuration: config.gameDuration || 60
    });
});
// Serve node_modules as a static directory
app.use('/node_modules', express.static(path.join(__dirname, 'node_modules')));
// Middleware to parse JSON bodies
app.use(bodyParser.json());

// Export user data as CSV
app.get('/export', (req, res) => {
    const query = 'SELECT * FROM user_data';
    db.all(query, [], (err, rows) => {
        if (err) {
            return res.status(500).json({ success: false, error: err.message });
        }
        exportUserDataAsCSV(res, rows);
    });
});

// Route to reset the database
app.post('/reset', (req, res) => {
    db.run('DROP TABLE IF EXISTS user_data', (err) => {
        if (err) {
            res.status(500).json({ success: false, error: err.message });
            return;
        }
        console.log("User table Dropped and Recreated..!")
        createTables(); // Recreate the table

        // Send reset message to Unity
        sendOSCMessage("/reset", "true");

        res.json({ success: true });
    });
});
// ---------------------------------- CSV EXPORT FUNCTION ----------------------------------
// Export user data to CSV
function exportUserDataAsCSV(res, rows) {
    const fields = ['id', 'player1', 'player2', 'totalPedalCount'];
    const opts = { fields };

    const modifiedRows = rows.map(row => ({
        id: row.id,
        player1: row.player1,
        player2: row.player2,
        totalPedalCount: row.totalPedalCount,
    }));

    try {
        const csv = parse(modifiedRows, opts);
        res.header('Content-Type', 'text/csv');
        res.attachment('user_data.csv');
        res.send(csv);
    } catch (err) {
        res.status(500).json({ success: false, error: err.message });
    }
}

// ---------------------------------- REGISTERING ADDRESS HANDLERS ----------------------------------

registerAddressHandler('/players/data', (value) => {
    console.log("Received JSON data from /players/data:", JSON.parse(value));
});

registerAddressHandler('/cycles/data', (value) => {
    console.log("Received string data from /cycles/data:", value);
});

registerAddressHandler('/gameStart', (value) => {
    console.log(`Game Start triggered: ${value}`);
});

registerAddressHandler('/gameRestart', (value) => {
    console.log(`Game Restart triggered: ${value}`);
});

registerAddressHandler('/oldStart', (value) => {
    console.log(`Game oldstsrt triggered: ${value}`);
});

registerAddressHandler('/newStart', (value) => {
    console.log(`Game new start triggered: ${value}`);
});


// ---------------------------------- SERVER STARTUP ----------------------------------

function getServerIPAddress() {
    const interfaces = os.networkInterfaces();
    for (const interfaceName in interfaces) {
        const addresses = interfaces[interfaceName];
        for (const addressInfo of addresses) {
            if (addressInfo.family === 'IPv4' && !addressInfo.internal) {
                return addressInfo.address;
            }
        }
    }
    return '0.0.0.0';
}

// Initialize all serial ports and start the server
console.log(chalk.gray('\n==========================================='));
console.log(chalk.gray('       LUMEN RIDE SERVER STARTING          '));
console.log(chalk.gray('===========================================\n'));

// Use config.json ports directly (hardcoded COM ports)
if (portNames.length > 0) {
    console.log(chalk.green(`\n✓ Using configured USB device(s) from config.json:`));
    console.log(chalk.bgWhite.bold(`   Player 1: ${chalk.blue.bold(config.player1)}   `));
    console.log(chalk.bgWhite.bold(`   Player 2: ${chalk.blue.bold(config.player2)}   `));
    console.log('');

    // Initialize all serial ports after a small delay
    setTimeout(() => {
        initializeAllSerialPorts();
    }, 500);
} else {
    console.log(chalk.yellow('No devices configured in config.json. Using auto-detection...'));
    // Fallback to auto-detection
    setTimeout(() => {
        findAllSiliconLabsPorts().then(foundPorts => {
            portNames = foundPorts;
            console.log(chalk.green(`\n✓ Found ${foundPorts.length} USB device(s). Initializing...`));
            initializeAllSerialPorts();
        }).catch((err) => {
            console.error(chalk.red('Failed to find USB devices:'), err.message);
        });
    }, 500);
}

console.log('Starting HTTP server...');
server.listen(port, '0.0.0.0', () => {
    const ipAddress = getServerIPAddress();
    console.log(chalk.green(`\n✓ Server is running on http://${ipAddress}:${port}`));
    console.log(chalk.cyan(`  Expected USB devices: ${NUM_USB_DEVICES}`));
    console.log(chalk.yellow.bold(`\n  Display URL: http://${ipAddress}:${port}/display`));
    console.log(chalk.gray('  Waiting for USB connections...\n'));
});