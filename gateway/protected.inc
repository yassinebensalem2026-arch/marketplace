limit_req zone=api burst=200 nodelay;
auth_request /_auth;
auth_request_set $uid   $upstream_http_x_user_id;
auth_request_set $roles $upstream_http_x_user_roles;
proxy_set_header X-User-Id $uid;
proxy_set_header X-User-Roles $roles;
proxy_set_header X-Forwarded-For $remote_addr;
