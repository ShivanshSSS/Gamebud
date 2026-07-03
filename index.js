//first main file created, needed to initialize the discord bot and to listen to voice
console.log("🚀 Script started! Loading dependencies...");
import 'dotenv/config';
import { Readable, PassThrough } from 'stream';
import { Client, GatewayIntentBits, Events } from 'discord.js';
import { 
    joinVoiceChannel, 
    createAudioPlayer, 
    createAudioResource, 
    StreamType, 
    EndBehaviorType 
} from '@discordjs/voice';
import WebSocket from 'ws';
import prism from 'prism-media';
console.log("loaded depenencies");
console.log("🔍 [Debug] Is Token Loaded?:", !!process.env.DISCORD_TOKEN);
console.log("🔍 [Debug] Gemini Key Character Length:", process.env.GEMINI_API_KEY ? process.env.GEMINI_API_KEY.length : 0);
console.log("🔍 [Debug] Gemini Key First 4 Characters:", process.env.GEMINI_API_KEY ? process.env.GEMINI_API_KEY.substring(0, 4) : "NONE");
const client= new Client({
    intents:[
        GatewayIntentBits.Guilds,
        GatewayIntentBits.GuildMessages,
        GatewayIntentBits.MessageContent,
        GatewayIntentBits.GuildVoiceStates
    ]
});
const GEMINI_WS_URL = `wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent?key=${encodeURIComponent(process.env.GEMINI_API_KEY)}`;
client.once('clientready', () => {
    console.log(`🎮 Game Buddy has successfully logged in as ${client.user.tag}! Ready for deployment!`);
});
client.on('messageCreate', async (message) => {
    if (message.author.bot) return;

    // Command to summon your companion into your current voice channel
    if (message.content === '!join') {
        const voiceChannel = message.member?.voice.channel;
        if (!voiceChannel) {
            return message.reply('You need to join a voice channel first!');
        }

        // 1. Establish connection to Discord Voice
        const connection = joinVoiceChannel({
            channelId: voiceChannel.id,
            guildId: voiceChannel.guild.id,
            adapterCreator: voiceChannel.guild.voiceAdapterCreator,
            selfMute: false,
            selfDeaf: false
        });

        message.reply(`Joined 🔊 ${voiceChannel.name}. Connecting to AI brain...`);
        
        // Start processing the audio stream pipeline
        handleVoiceSession(connection, message.author.id);
    }
});

async function handleVoiceSession(connection, targetUserId) {
    const aiSocket = new WebSocket(GEMINI_WS_URL);
    const audioPlayer = createAudioPlayer();
    connection.subscribe(audioPlayer);

    let aiOutputStream = null;
    
    // 🚪 Voice Gate: Tracks whether the user is actively vocalizing
    let isUserSpeaking = false; 

    // 🎙️ Vocal Entry: Lights up when Discord registers you speaking
    connection.receiver.speaking.on('start', (speakingUserId) => {
        if (speakingUserId === targetUserId) {
            console.log("🗣️ [User Speaking] Voice gate opened. Streaming active microphone frames...");
            isUserSpeaking = true;
            
            // Interrupt the AI immediately if you start talking over it
            audioPlayer.stop();
            if (aiOutputStream) {
                aiOutputStream.end();
                aiOutputStream = null;
            }
        }
    });

    // 🛑 Vocal Exit: Fires when you stop making sound
    connection.receiver.speaking.on('end', (speakingUserId) => {
        if (speakingUserId === targetUserId) {
            console.log("📝 [Speech Paused] Voice gate sealed. Transmitting audioStreamEnd to cloud...");
            isUserSpeaking = false;
            
            // Notify Gemini that the current audio block is ready to be answered
            if (aiSocket.readyState === WebSocket.OPEN) {
                const endStreamSignal = {
                    realtimeInput: {
                        audioStreamEnd: true
                    }
                };
                aiSocket.send(JSON.stringify(endStreamSignal));
            }
        }
    });

    aiSocket.on('open', () => {
        console.log('🔗 [AI Brain] WebSocket connection established successfully.');
        
        const setupMessage = {
            setup: {
                model: "models/gemini-3.1-flash-live-preview", 
                generationConfig: {
                    responseModalities: ["AUDIO"],
                    speechConfig: {
                        voiceConfig: {
                            prebuiltVoiceConfig: {
                                voiceName: "Aoede" 
                            }
                        }
                    }
                },
                systemInstruction: {
                    parts: [{ text: "You are a witty, tactical gaming buddy hanging out on Discord. Keep responses short, highly conversational, and direct." }]
                }
            }
        };
        aiSocket.send(JSON.stringify(setupMessage));
        console.log('🚀 [AI Brain] Configuration handshake transmitted.');
        
        // Unblock local Discord UDP channel path bindings
        audioPlayer.play(createAudioResource(Readable.from(Buffer.from([0xf8, 0xff, 0xfe])), { 
            inputType: StreamType.Opus 
        }));

        // Fire up our gated stream listener
        startPersistentAudioStream(connection, targetUserId, aiSocket, () => isUserSpeaking);
    });

    aiSocket.on('message', (data) => {
        try {
            const rawString = data.toString();
            const response = JSON.parse(rawString);
            const serverContent = response.serverContent || response.server_content;
            
            if (!serverContent) return;
            
            const modelTurn = serverContent.modelTurn || serverContent.model_turn;
            const parts = modelTurn?.parts || serverContent.parts;
            
            if (!parts || parts.length === 0) return;

            // Lights up precisely when Gemini starts delivering vocal response chunks
            console.log(`\n📥 [AI Response Received] Payload segment size: ${rawString.length} characters.`);
            
            for (let idx = 0; idx < parts.length; idx++) {
                const part = parts[idx];
                const inlineData = part.inlineData || part.inline_data;
                const base64Data = inlineData?.data;
                
                if (base64Data) {
                    const rawPcm24kHzMono = Buffer.from(base64Data, 'base64');
                    
                    // Upsample 24kHz Mono -> 48kHz Stereo PCM via math multiplication
                    const inputSamples = rawPcm24kHzMono.length / 2;
                    const outputBuffer = Buffer.alloc(inputSamples * 8); 
                    
                    let outIdx = 0;
                    for (let i = 0; i < rawPcm24kHzMono.length; i += 2) {
                        if (i + 1 >= rawPcm24kHzMono.length) break;
                        const sample = rawPcm24kHzMono.readInt16LE(i);
                        
                        outputBuffer.writeInt16LE(sample, outIdx);
                        outputBuffer.writeInt16LE(sample, outIdx + 2);
                        outputBuffer.writeInt16LE(sample, outIdx + 4);
                        outputBuffer.writeInt16LE(sample, outIdx + 6);
                        outIdx += 8;
                    }
                    
                    if (!aiOutputStream) {
                        console.log("   🔊 [Audio Player] Activating continuous pure JS PCM audio feed...");
                        aiOutputStream = new PassThrough();
                        
                        const resource = createAudioResource(aiOutputStream, {
                            inputType: StreamType.Raw 
                        });
                        audioPlayer.play(resource);
                    }
                    
                    aiOutputStream.write(outputBuffer);
                }
                
                if (part.text) {
                    console.log(`   📝 [AI Transcript]: "${part.text}"`);
                }
            }
            
            const isTurnComplete = serverContent.turnComplete || serverContent.turn_complete;
            if (isTurnComplete && aiOutputStream) {
                console.log("🛑 [Turn Boundary] Response streaming complete. Sealing buffer line.");
                aiOutputStream.end();
                aiOutputStream = null;
            }
        } catch (err) {
            console.error('❌ [Critical Output Parser Crash]:', err);
        }
    });

    aiSocket.on('close', (code, reason) => console.log(`🔌 [AI Brain] Socket closed. Code: ${code}, Reason: ${reason}`));
    aiSocket.on('error', (err) => console.error('❌ [AI Brain Error]:', err));
}

function startPersistentAudioStream(connection, userId, aiSocket, getSpeakingState) {
    console.log("🎙️ [Pipeline] Binding direct microphone subscription link...");
    const receiver = connection.receiver;

    const userAudioStream = receiver.subscribe(userId, {
        end: { behavior: EndBehaviorType.Manual }
    });

    const opusDecoder = new prism.opus.Decoder({ rate: 48000, channels: 2 }); 
    userAudioStream.pipe(opusDecoder);

    opusDecoder.on('data', (pcmFrame) => {
        // 🛡️ THE VOICE GATE GUARD: Drops chunks immediately if the user is silent
        if (!getSpeakingState()) return;
        if (aiSocket.readyState !== WebSocket.OPEN) return;

        const outputSamples = Math.floor(pcmFrame.length / 12); 
        if (outputSamples <= 0) return;
        
        const outputBuffer = Buffer.alloc(outputSamples * 2); 

        let outputIndex = 0;
        for (let i = 0; i < pcmFrame.length; i += 12) {
            if (i + 3 >= pcmFrame.length) break;
            
            const left = pcmFrame.readInt16LE(i);
            const right = pcmFrame.readInt16LE(i + 2);
            const mono = Math.floor((left + right) / 2);

            outputBuffer.writeInt16LE(mono, outputIndex);
            outputIndex += 2;
        }

        console.log(`🚀 [Pipeline Success]: Streamed ${outputBuffer.length} bytes of vocal PCM.`);

        const realtimeInput = {
            realtimeInput: {
                audio: {
                    mimeType: "audio/pcm;rate=16000",
                    data: outputBuffer.toString('base64')
                }
            }
        };
        aiSocket.send(JSON.stringify(realtimeInput));
    });

    userAudioStream.on('error', (err) => console.error('⚠️ [Stream Error]:', err.message));
    opusDecoder.on('error', (err) => console.error('⚠️ [Decoder Error]:', err.message));
}

function transcodeAiAudioToDiscord(pcmBuffer) {
    // Converts Gemini's native 24kHz Mono output back up into Discord's 48kHz Stereo layout
    const playerStream = new prism.FFmpeg({
        args: [
            '-f', 's16le', '-ar', '24000', '-ac', '1', '-i', 'pipe:0',
            '-acodec', 'libopus', '-ar', '48000', '-ac', '2', '-f', 'opus', 'pipe:1'
        ]
    });
    playerStream.end(pcmBuffer);
    return playerStream;
}
client.login(process.env.DISCORD_TOKEN);
console.log("🔑 Attempting to authenticate and log into Discord...");
client.login(process.env.DISCORD_TOKEN);