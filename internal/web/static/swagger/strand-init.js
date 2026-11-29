// Swagger UI for the Strand Web API v2. Kept out of the HTML so the page works under CSP default-src 'self'.
// Requests made with "Try it out" carry the console session cookie; writes also need the CSRF token of the
// session (read from the page), unless the user clicked Authorize and gave an API token.
window.addEventListener('DOMContentLoaded', function () {
  var meta = document.querySelector('meta[name="strand-csrf"]');
  var csrf = meta ? meta.getAttribute('content') : '';
  window.ui = SwaggerUIBundle({
    url: '/api/v2/openapi.json',
    dom_id: '#swagger-ui',
    deepLinking: true,
    persistAuthorization: false,
    tryItOutEnabled: false,
    displayRequestDuration: true,
    requestInterceptor: function (req) {
      var m = (req.method || 'GET').toUpperCase();
      if (csrf && m !== 'GET' && m !== 'HEAD' && !(req.headers && req.headers.Authorization)) {
        req.headers['X-CSRF-Token'] = csrf;
      }
      return req;
    }
  });
});
