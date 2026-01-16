// SPDX-License-Identifier: BSD-3-Clause

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <sys/types.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/sendfile.h>
#include <sys/eventfd.h>
#include <libaio.h>
#include <errno.h>

#include "aws.h"
#include "utils/util.h"
#include "utils/debug.h"
#include "utils/sock_util.h"
#include "utils/w_epoll.h"
#define MAX_EVENTS  128

/* server socket file descriptor */
static int listenfd;

/* epoll file descriptor */
static int epollfd;

static int aws_on_path_cb(http_parser *p, const char *buf, size_t len)
{
	struct connection *conn = (struct connection *)p->data;

	memcpy(conn->request_path, buf, len);
	conn->request_path[len] = '\0';
	conn->have_path = 1;

	return 0;
}

static void connection_prepare_send_reply_header(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the reply header. */
	int n = snprintf(conn->send_buffer, sizeof(conn->send_buffer),
			"HTTP/1.1 200 OK\r\n"
			"Content-Length: %zu\r\n"
			"Connection: close\r\n"
			"\r\n",
			conn->file_size);
	conn->send_len = n;
}

static void connection_prepare_send_404(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the 404 header. */
	int n = snprintf(conn->send_buffer, sizeof(conn->send_buffer),
			"HTTP/1.1 404 Not Found\r\n"
			"Content-Length: 0\r\n"
			"Connection: close\r\n"
			"\r\n");
	conn->send_len = n;
}

static enum resource_type connection_get_resource_type(struct connection *conn)
{
	/* TODO: Get resource type depending on request path/filename. Filename should
	 * point to the static or dynamic folder.
	 */
	if (strstr(conn->request_path, AWS_REL_STATIC_FOLDER))
		return RESOURCE_TYPE_STATIC;
	 else if (strstr(conn->request_path, AWS_REL_DYNAMIC_FOLDER))
		return RESOURCE_TYPE_DYNAMIC;
	return RESOURCE_TYPE_NONE;
}


struct connection *connection_create(int sockfd)
{
	/* TODO: Initialize connection structure on given socket. */
	struct connection *conn = malloc(sizeof(*conn));
	DIE(conn == NULL, "malloc");

	memset(conn, 0, sizeof(*conn));
	conn->sockfd = sockfd;
	conn->fd = -1;
	conn->state = STATE_INITIAL;
	
	conn->eventfd = -1;
	conn->ctx = 0; 
	
	return conn;
}

void connection_start_async_io(struct connection *conn)
{
	/* TODO: Start asynchronous operation (read from file).
	 * Use io_submit(2) & friends for reading data asynchronously.
	 */
	if (conn->ctx == 0) {
		if (io_setup(MAX_EVENTS, &conn->ctx) < 0) {
			connection_remove(conn); return;
		}
	}
	
	if (conn->eventfd == -1) {
		conn->eventfd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
		if (conn->eventfd < 0) { connection_remove(conn); return; }
		w_epoll_add_ptr_in(epollfd, conn->eventfd, conn);
	}

	size_t bytes_to_read = sizeof(conn->send_buffer);
	if (conn->file_size - conn->file_pos < bytes_to_read)
		bytes_to_read = conn->file_size - conn->file_pos;

	io_prep_pread(&conn->iocb, conn->fd, conn->send_buffer, bytes_to_read, conn->file_pos);
	io_set_eventfd(&conn->iocb, conn->eventfd);
	conn->piocb[0] = &conn->iocb;

	w_epoll_remove_ptr(epollfd, conn->sockfd, conn);

	if (io_submit(conn->ctx, 1, conn->piocb) < 0) {
		connection_remove(conn);
	}
}

void connection_remove(struct connection *conn)
{
	/* TODO: Remove connection handler. */
	if (conn->sockfd != -1) {
		close(conn->sockfd);
		conn->sockfd = -1;
	}
	if (conn->fd != -1) {
		close(conn->fd);
		conn->fd = -1;
	}
	if (conn->eventfd != -1) {
		close(conn->eventfd);
		conn->eventfd = -1;
	}
	if (conn->ctx != 0) {
		io_destroy(conn->ctx);
		conn->ctx = 0;
	}

	conn->state = STATE_CONNECTION_CLOSED;
	free(conn);
}

void handle_new_connection(void)
{
	/* TODO: Handle a new connection request on the server socket. */
	struct sockaddr_in addr;
	socklen_t addrlen = sizeof(struct sockaddr_in);
	int new_sockfd;
	int rc;
	int flags;

	/* TODO: Accept new connection. */
	new_sockfd = accept(listenfd, (struct sockaddr *)&addr, &addrlen);
	DIE(new_sockfd < 0, "accept");

	/* TODO: Set socket to be non-blocking. */
	flags = fcntl(new_sockfd, F_GETFL, 0);
	DIE(flags < 0, "fcntl-F_GETFL");

	rc = fcntl(new_sockfd, F_SETFL, flags | O_NONBLOCK);
	DIE(rc < 0, "fcntl-F_SETFL");

	/* TODO: Instantiate new connection handler. */
	struct connection *conn = connection_create(new_sockfd);

	/* TODO: Add socket to epoll. */
	rc = w_epoll_add_ptr_in(epollfd, new_sockfd, conn);
	DIE(rc < 0, "w_epoll_add_ptr_in");

	/* TODO: Initialize HTTP_REQUEST parser. */
	http_parser_init(&conn->request_parser, HTTP_REQUEST);
	conn->request_parser.data = conn;
}

void receive_data(struct connection *conn)
{
	/* TODO: Receive message on socket.
	 * Store message in recv_buffer in struct connection.
	 */
	ssize_t bytes_received;
	int rc;
	bytes_received = recv(conn->sockfd,
			conn->recv_buffer + conn->recv_len,
			sizeof(conn->recv_buffer) - conn->recv_len,
			0);
	if (bytes_received == 0) {
		connection_remove(conn);
	} else if (bytes_received < 0) {
		if (errno != EAGAIN && errno != EWOULDBLOCK) {
			connection_remove(conn);
		}
	} else {
		conn->recv_len += bytes_received;

		if (strstr(conn->recv_buffer, "\r\n\r\n") != NULL) {
			rc = parse_header(conn);
			if (rc == 0) {
				rc = w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
				DIE(rc < 0, "w_epoll_update_ptr_out");
			}
		}
	}
}

int connection_open_file(struct connection *conn)
{
	/* TODO: Open file and update connection fields. */
	struct stat st;
	char *filename;

	conn->res_type = connection_get_resource_type(conn);
	if (conn->res_type == RESOURCE_TYPE_NONE) {
		return -1;
	}

	filename = conn->request_path;
	if (filename[0] == '/') {
		filename++;
	}

	conn->fd = open(filename, O_RDONLY);
	if (conn->fd < 0) {
		conn->state = STATE_SENDING_404;
		return -1;
	}

	if (fstat(conn->fd, &st) < 0) {
		close(conn->fd);
		conn->fd = -1;
		conn->state = STATE_SENDING_404;
		return -1;
	}

	conn->file_size = st.st_size;


	return 0;
}

void connection_complete_async_io(struct connection *conn)
{
	/* TODO: Complete asynchronous operation; operation returns successfully.
	 * Prepare socket for sending.
	 */
	struct io_event events[1];
	uint64_t val;
	
	int rc = read(conn->eventfd, &val, sizeof(val));
	if (rc < 0 && errno != EAGAIN) {
		connection_remove(conn); return;
	}

	rc = io_getevents(conn->ctx, 1, 1, events, NULL);
	if (rc > 0) {
		size_t bytes_read = events[0].res;
		
		ssize_t sent = send(conn->sockfd, conn->send_buffer, bytes_read, 0);
		if (sent < 0) { connection_remove(conn); return; }

		conn->file_pos += sent;

		if (conn->file_pos == conn->file_size) {
			connection_remove(conn);
		} else {
			connection_start_async_io(conn);
		}
	}
}

int parse_header(struct connection *conn)
{
	/* TODO: Parse the HTTP header and extract the file path. */
	/* Use mostly null settings except for on_path callback. */
	http_parser_settings settings_on_path = {
		.on_message_begin = 0,
		.on_header_field = 0,
		.on_header_value = 0,
		.on_path = aws_on_path_cb,
		.on_url = 0,
		.on_fragment = 0,
		.on_query_string = 0,
		.on_body = 0,
		.on_headers_complete = 0,
		.on_message_complete = 0
	};

	http_parser_execute(&conn->request_parser,
			&settings_on_path,
			conn->recv_buffer,
			conn->recv_len);

	if (conn->have_path) {
		if (connection_open_file(conn) < 0) {
			conn->state = STATE_SENDING_404;
			return 0;
		} else {
			conn->state = STATE_SENDING_HEADER;
			return 0;
		}
	}
	return -1;
}

enum connection_state connection_send_static(struct connection *conn)
{
	/* TODO: Send static data using sendfile(2). */
	ssize_t bytes_sent;
	
	bytes_sent = sendfile(conn->sockfd, conn->fd, 
						  (off_t *)&conn->file_pos, 
						  conn->file_size - conn->file_pos);

	if (bytes_sent < 0) {
		if (errno == EAGAIN || errno == EWOULDBLOCK) {
			return STATE_SENDING_DATA;
		}
		return STATE_CONNECTION_CLOSED;
	}

	if (conn->file_pos == conn->file_size) {
		return STATE_DATA_SENT;
	}

	return STATE_SENDING_DATA;
}

int connection_send_data(struct connection *conn)
{
	/* May be used as a helper function. */
	/* TODO: Send as much data as possible from the connection send buffer.
	 * Returns the number of bytes sent or -1 if an error occurred
	 */
	ssize_t bytes_sent;

	bytes_sent = send(conn->sockfd,
			conn->send_buffer + conn->send_pos,
			conn->send_len - conn->send_pos,
			0);
	if (bytes_sent < 0) {
		if (errno == EAGAIN || errno == EWOULDBLOCK) {	
			return 0;
		}
		return -1;
	}

	conn->send_pos += bytes_sent;

	if (conn->send_pos == conn->send_len) {
		return 0;
	}

	return 1;
}


int connection_send_dynamic(struct connection *conn)
{
	/* TODO: Read data asynchronously.
	 * Returns 0 on success and -1 on error.
	 */
	conn->state = STATE_ASYNC_ONGOING;
	connection_start_async_io(conn);
	return 0;
}


void handle_input(struct connection *conn)
{
	/* TODO: Handle input information: may be a new message or notification of
	 * completion of an asynchronous I/O operation.
	 */

	switch (conn->state) {
	default:
		printf("shouldn't get here %d\n", conn->state);
	}
}

void handle_output(struct connection *conn)
{
	/* TODO: Handle output information: may be a new valid requests or notification of
	 * completion of an asynchronous I/O operation or invalid requests.
	 */

	int rc;
	enum connection_state state;

	while (1) {
		switch (conn->state) {
		case STATE_SENDING_HEADER:
			if (conn->send_len == 0) {
				connection_prepare_send_reply_header(conn);
			}
			
			rc = connection_send_data(conn);
			if (rc < 0) {
				connection_remove(conn);
				return;
			}

			if (conn->send_pos < conn->send_len) {
				return;
			}

			conn->send_pos = 0;
			conn->send_len = 0;
			
			if (conn->res_type == RESOURCE_TYPE_STATIC) {
				conn->state = STATE_SENDING_DATA;
				continue; 
			} else if (conn->res_type == RESOURCE_TYPE_DYNAMIC) {
				connection_send_dynamic(conn);
				return;
			}
			break;

		case STATE_SENDING_404:
			if (conn->send_len == 0) {
				connection_prepare_send_404(conn);
			}
			rc = connection_send_data(conn);
			if (rc < 0) {
				connection_remove(conn);
				return;
			}
			if (conn->send_pos == conn->send_len) {
				connection_remove(conn);
				return;
			}
			return;

		case STATE_SENDING_DATA:
			state = connection_send_static(conn);
			
			if (state == STATE_DATA_SENT) {
				connection_remove(conn);
				return;
			}
			if (state == STATE_CONNECTION_CLOSED) {
				connection_remove(conn);
				return;
			}
			return;

		default:
			ERR("Unexpected state\n");
			exit(1);
		}
	}
}

void handle_client(uint32_t event, struct connection *conn)
{
	/* TODO: Handle new client. There can be input and output connections.
	 * Take care of what happened at the end of a connection.
	 */

	if (conn->state == STATE_ASYNC_ONGOING) {
		if (event & EPOLLIN) {
			connection_complete_async_io(conn);
		}
		return;
	}

	if (event & (EPOLLHUP | EPOLLERR)) {
		connection_remove(conn);
		return;
	} else if (event & EPOLLIN) {
		receive_data(conn);
	} else if (event & EPOLLOUT) {
		handle_output(conn);
	}
}

int main(void)
{
	int rc;

	/* TODO: Initialize asynchronous operations. */

	/* TODO: Initialize multiplexing. */
	epollfd = w_epoll_create();
	DIE(epollfd < 0, "w_epoll_create");

	/* TODO: Create server socket. */
	listenfd = tcp_create_listener(AWS_LISTEN_PORT, 128);
	DIE(listenfd < 0, "tcp_create_listener");

	/* TODO: Add server socket to epoll object*/
	rc = w_epoll_add_fd_in(epollfd, listenfd);
	DIE(rc < 0, "w_epoll_add_fd_in");

	/* Uncomment the following line for debugging. */
	// dlog(LOG_INFO, "Server waiting for connections on port %d\n", AWS_LISTEN_PORT);

	/* server main loop */
	while (1) {
		struct epoll_event rev;

		/* TODO: Wait for events. */
		rc = w_epoll_wait_infinite(epollfd, &rev);
		DIE(rc < 0, "w_epoll_wait_infinite");

		/* TODO: Switch event types; consider
		 *   - new connection requests (on server socket)
		 *   - socket communication (on connection sockets)
		 */
		if (rev.data.fd == listenfd) {
			handle_new_connection();
		} else {
			handle_client(rev.events, rev.data.ptr);
		}
	}

	return 0;
}
