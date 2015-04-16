```java
public class TestApp {

	Observable<Response> process() {

		return Observable.create(new Observable.OnSubscribe<Response>() {

			@Override public void call(final Subscriber<? super Response> subscriber) {
				System.out.println("send first request");
				Observable<Response> firstObs = first("ok");
				firstObs.filter(Response::sucess).subscribe(response -> {
					System.out.println("send second request");
					first("fail").subscribe(new Action1<Response>() {
						@Override public void call(Response response) {
							System.out.println("second request completed: status = " + response.status);
							subscriber.onNext(response);
							subscriber.onCompleted();
						}
					});

				});

				firstObs.filter(Response::failure).subscribe(response -> {
							System.out.println("first request failed");
							subscriber.onNext(response);
							subscriber.onCompleted();
						}
				);
			}
		});

	}

	Observable<Response> first(String request) {

		Observable<Response> ob = Observable.just(request).doOnNext(aBoolean -> {
			if ("throw".equals(request)) {
				throw new RuntimeException();
			}
		}).onErrorReturn(throwable -> "fail").map(new Func1<String, Response>() {
			@Override public Response call(String state) {
				return new Response(!state.equals("fail"));
			}
		});
		return ob;
	}

	public static void main(String[] args) {
		new TestApp().process().subscribe(new Observer<Response>() {
			@Override public void onCompleted() {
				System.out.println("done");
			}

			@Override public void onError(Throwable e) {

			}

			@Override public void onNext(Response response) {
				System.out.println(response);
			}
		});
	}
}
```

Response:
```java
public class Response {

	boolean status;

	public Response(boolean status) {
		this.status = status;
	}

	public boolean sucess() {
		return status;
	}

	public boolean failure() {
		return !sucess();
	}

	@Override public String toString() {
		return "Response{" +
				"status=" + status +
				'}';
	}
}
```