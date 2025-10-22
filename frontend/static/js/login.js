// Login page functionality
document.addEventListener('DOMContentLoaded', function () {
    const loginForm = document.getElementById('loginForm');
    const roleButtons = document.querySelectorAll('.role-btn');
    const errorMessage = document.getElementById('errorMessage');
    const usernameInput = document.getElementById('username');
    const passwordInput = document.getElementById('password');

    // Quick login with role buttons
    roleButtons.forEach(btn => {
        btn.addEventListener('click', function () {
            const username = this.dataset.username;
            const password = this.dataset.password;
            usernameInput.value = username;
            passwordInput.value = password;
            loginForm.dispatchEvent(new Event('submit'));
        });
    });

    // Login form submission
    loginForm.addEventListener('submit', async function (e) {
        e.preventDefault();

        const username = usernameInput.value;
        const password = passwordInput.value;

        try {
            errorMessage.style.display = 'none';

            // Call auth service
            const formData = new URLSearchParams();
            formData.append('username', username);
            formData.append('password', password);

            const response = await fetch('http://localhost:8005/token', {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/x-www-form-urlencoded',
                },
                body: formData
            });

            if (response.ok) {
                const data = await response.json();

                // Store token and user info
                localStorage.setItem('token', data.access_token);
                localStorage.setItem('username', data.username);
                localStorage.setItem('role', data.role);

                // Redirect to dashboard
                window.location.href = '/dashboard';
            } else {
                errorMessage.textContent = 'Invalid username or password';
                errorMessage.style.display = 'block';
            }
        } catch (error) {
            console.error('Login error:', error);
            errorMessage.textContent = 'Login failed. Please try again.';
            errorMessage.style.display = 'block';
        }
    });
});
