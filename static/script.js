// Состояние приложения
let ws = null;
let token = localStorage.getItem('token');
let currentUser = null;
let dialogues = [];
let currentDialogueId = null;
let messageOffset = 0;
const MESSAGE_LIMIT = 20;

// Элементы DOM
const authScreen = document.getElementById('auth-screen');
const chatScreen = document.getElementById('chat-screen');
const loginTab = document.getElementById('login-tab');
const registerTab = document.getElementById('register-tab');
const loginForm = document.getElementById('login-form');
const registerForm = document.getElementById('register-form');
const loginError = document.getElementById('login-error');
const registerError = document.getElementById('register-error');
const logoutBtn = document.getElementById('logout-btn');
const dialoguesContainer = document.getElementById('dialogues-container');
const messagesContainer = document.getElementById('messages-container');
const currentDialogueTitle = document.getElementById('current-dialogue-title');
const messageText = document.getElementById('message-text');
const sendMessageBtn = document.getElementById('send-message-btn');
const loginLogin = document.getElementById('login-login');
const loginPassword = document.getElementById('login-password');
const registerLogin = document.getElementById('register-login');
const registerPassword = document.getElementById('register-password');
const registerUsername = document.getElementById('register-username');

// Переключение вкладок
loginTab.addEventListener('click', () => {
    loginTab.classList.add('active');
    registerTab.classList.remove('active');
    loginForm.classList.add('active');
    registerForm.classList.remove('active');
    loginError.textContent = '';
});

registerTab.addEventListener('click', () => {
    registerTab.classList.add('active');
    loginTab.classList.remove('active');
    registerForm.classList.add('active');
    loginForm.classList.remove('active');
    registerError.textContent = '';
});

// Отправка формы входа
loginForm.addEventListener('submit', (e) => {
    e.preventDefault();
    const login = loginLogin.value.trim();
    const password = loginPassword.value.trim();
    if (!login || !password) return;

    sendRequest('login', { login, password });
});

// Отправка формы регистрации
registerForm.addEventListener('submit', (e) => {
    e.preventDefault();
    const login = registerLogin.value.trim();
    const password = registerPassword.value.trim();
    const username = registerUsername.value.trim();
    if (!login || !password || !username) return;

    sendRequest('registration', {
        data: { login, password, username }
    });
});

// Выход
logoutBtn.addEventListener('click', () => {
    if (token) {
        sendRequest('logout', { token });
    } else {
        resetToAuth();
    }
});

// Отправка сообщения
sendMessageBtn.addEventListener('click', sendMessage);
messageText.addEventListener('keypress', (e) => {
    if (e.key === 'Enter') sendMessage();
});

function sendMessage() {
    const msg = messageText.value.trim();
    if (!msg || !currentDialogueId || !token) return;
    sendRequest('send_message', {
        token,
        dialogue_id: currentDialogueId,
        message: msg
    });
    messageText.value = '';
}

// Подключение WebSocket
function connectWebSocket() {
    if (ws && ws.readyState === WebSocket.OPEN) return;
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    ws = new WebSocket(`${protocol}//${window.location.host}/ws`);

    ws.onopen = () => {
        console.log('WebSocket connected');
        // Если есть сохранённый токен, пытаемся восстановить сессию? 
        // В вашем API нет отдельного метода, поэтому просто ждём действий пользователя.
    };

    ws.onmessage = (event) => {
        const response = JSON.parse(event.data);
        handleResponse(response);
    };

    ws.onclose = () => {
        console.log('WebSocket disconnected');
        // Можно попытаться переподключиться через несколько секунд
        setTimeout(connectWebSocket, 3000);
    };

    ws.onerror = (error) => {
        console.error('WebSocket error:', error);
    };
}

// Отправка запроса на сервер
function sendRequest(action, data) {
    if (!ws || ws.readyState !== WebSocket.OPEN) {
        alert('Нет соединения с сервером');
        return;
    }
    const request = { action, ...data };
    ws.send(JSON.stringify(request));
}

// Обработка ответов от сервера
function handleResponse(res) {
    console.log('Response:', res);

    // Глобальные ошибки
    if (res.status === 'error') {
        // Если ошибка на экране авторизации, показываем там
        if (!authScreen.classList.contains('hidden')) {
            if (loginForm.classList.contains('active')) {
                loginError.textContent = res.message;
            } else {
                registerError.textContent = res.message;
            }
        } else {
            alert('Ошибка: ' + res.message);
        }
        return;
    }

    // Обработка специфичных ответов
    if (res.token) { // Ответ на login
        token = res.token;
        currentUser = { id: res.userid, username: res.username };
        localStorage.setItem('token', token);
        localStorage.setItem('user', JSON.stringify(currentUser));
        showChatScreen();
        loadDialogues();
    } else if (res.message === 'user registered!') { // Ответ на registration
        // После успешной регистрации можно автоматически показать форму входа
        loginTab.click();
        loginLogin.value = registerLogin.value;
        loginPassword.value = registerPassword.value;
        registerLogin.value = '';
        registerPassword.value = '';
        registerUsername.value = '';
        loginError.textContent = 'Регистрация успешна! Теперь войдите.';
    } else if (res.dialogues !== undefined) { // Ответ на get_dialogues
        dialogues = res.dialogues;
        renderDialogues();
        if (dialogues.length > 0 && !currentDialogueId) {
            selectDialogue(dialogues[0].id);
        }
    } else if (res.messages !== undefined) { // Ответ на get_messages
        renderMessages(res.messages, res.has_more);
    } else if (res.action === 'logout' && res.status === 'success') {
        resetToAuth();
    } else if (res.action === 'send_message' && res.status === 'success') {
        // Сообщение отправлено, можно обновить список сообщений (сервер сам разошлёт)
        // Мы просто очистим поле ввода и, возможно, добавим сообщение в локальный список,
        // но сервер пришлёт его через широковещательную рассылку? Пока просто загрузим последние.
        // Для простоты будем перезагружать сообщения после отправки
        if (currentDialogueId) {
            loadMessages(currentDialogueId, true);
        }
    }
}

// Загрузка списка диалогов
function loadDialogues() {
    sendRequest('get_dialogues', { token });
}

// Загрузка сообщений диалога
function loadMessages(dialogueId, reset = false) {
    if (reset) {
        messageOffset = 0;
        messagesContainer.innerHTML = '';
    }
    sendRequest('get_messages', {
        token,
        dialogue_id: dialogueId,
        limit: MESSAGE_LIMIT,
        offset: messageOffset
    });
    messageOffset += MESSAGE_LIMIT;
}

// Рендер списка диалогов
function renderDialogues() {
    dialoguesContainer.innerHTML = '';
    dialogues.forEach(d => {
        const div = document.createElement('div');
        div.className = `dialogue-item ${d.id === currentDialogueId ? 'active' : ''}`;
        div.dataset.id = d.id;
        div.innerHTML = `
            <div class="title">${d.title || 'Без названия'}</div>
            <div class="last-message">${d.last_message || 'Нет сообщений'}</div>
        `;
        div.addEventListener('click', () => selectDialogue(d.id));
        dialoguesContainer.appendChild(div);
    });
}

// Выбор диалога
function selectDialogue(dialogueId) {
    currentDialogueId = dialogueId;
    messageOffset = 0;
    messagesContainer.innerHTML = '';
    document.querySelectorAll('.dialogue-item').forEach(el => {
        el.classList.toggle('active', el.dataset.id == dialogueId);
    });
    const dialogue = dialogues.find(d => d.id === dialogueId);
    currentDialogueTitle.textContent = dialogue ? dialogue.title : 'Чат';
    loadMessages(dialogueId);
}

// Рендер сообщений
function renderMessages(messages, hasMore) {
    messages.forEach(msg => {
        const isOwn = msg.sender_id == currentUser.id;
        const div = document.createElement('div');
        div.className = `message ${isOwn ? 'own' : ''}`;
        const time = new Date(msg.sent_at).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
        div.innerHTML = `
            <div class="sender">${isOwn ? 'Вы' : msg.sender_username}</div>
            <div class="content">${msg.content}</div>
            <div class="time">${time}</div>
        `;
        messagesContainer.appendChild(div);
    });
    messagesContainer.scrollTop = messagesContainer.scrollHeight;
}

// Показать экран чата
function showChatScreen() {
    authScreen.classList.add('hidden');
    chatScreen.classList.remove('hidden');
}

// Сброс к экрану авторизации
function resetToAuth() {
    token = null;
    currentUser = null;
    currentDialogueId = null;
    dialogues = [];
    localStorage.removeItem('token');
    localStorage.removeItem('user');
    authScreen.classList.remove('hidden');
    chatScreen.classList.add('hidden');
    loginForm.reset();
    registerForm.reset();
    loginError.textContent = '';
    registerError.textContent = '';
    loginTab.click(); // переключиться на вкладку входа
}

// Инициализация при загрузке страницы
connectWebSocket();

// Проверка сохранённой сессии
if (token) {
    // Пытаемся восстановить сессию? Нет метода, просто показываем чат и пробуем загрузить диалоги
    // Если токен протух, сервер вернёт ошибку при первом запросе
    const storedUser = localStorage.getItem('user');
    if (storedUser) {
        currentUser = JSON.parse(storedUser);
    }
    showChatScreen();
    loadDialogues();
}