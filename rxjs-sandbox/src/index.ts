import { catchError, concatMap, delay, forkJoin, from, Observable, of, retry, timeout, timer, defer } from "rxjs"

const loginPromise = ( userID: number ) => {
  console.log('loginPromise', userID);
  return Promise.resolve({
    userID,
    user: 'John Doe',
    token: '1234567890',
  })
}

const getProfilePromise = (userID: number) => {
  console.log('getProfilePromise', userID);
  return Promise.resolve({
    userID,
    user: 'John Doe',
    email: 'john.doe@example.com',
    address: '123 Main St, Anytown, USA',
    phone: '123-456-7890',
    company: 'Example Inc.',
    jobTitle: 'Software Engineer',
    skills: ['JavaScript', 'TypeScript', 'React', 'Node.js'],
    interests: ['Reading', 'Traveling', 'Gaming'],
    hobbies: ['Reading', 'Traveling', 'Gaming'],
    pets: ['Dog', 'Cat'],
    cars: ['Car', 'Bike'],
    books: ['Book', 'Magazine'],
  })
}

let orderAvailable = false;
setTimeout(() => {
  orderAvailable = true;
  console.log('orderAvailable status changed to', orderAvailable);
}, 2000);

function getOrdersPromise(userID: number) {
  if (!orderAvailable) {
    return Promise.reject(new Error('Order not available'));
  }

  const ordesrs = [
    {
      orderID: 2,
      orderDate: '2026-01-01',
      orderTotal: 100,
    },
    {
        orderID: 3,
      orderDate: '2026-01-02',
      orderTotal: 200,
    },
    {
      orderID: 4,
      orderDate: '2026-01-03',
      orderTotal: 300,
    },
  ]

  const order = ordesrs.find(order => order.orderID === userID);
  if (!order) {
    return Promise.reject(new Error('Order not found'));
  }

  return Promise.resolve(order)
}

const execute = (userID: number, callback: () => void) => {
  defer(() => 
    from(loginPromise(userID))
    .pipe(
      concatMap(login => 
        forkJoin({
          login: of(login),
          profile: from(getProfilePromise(login.userID)),
          orders: defer(() => from(getOrdersPromise(login.userID))).pipe(retry({ count: 4, delay: (_, attempt) => {
            console.log('retrying...');
            return timer(attempt * 1000)
          }}))
        }),
      ),
      catchError(err => of(null)),
  ))
  .subscribe({
    next: (value) => {
      console.log(value);
    },
    error: (error) => {
      console.error(error);
    },
    complete: () => {
      callback();
    },
  })
}

execute(2, () => {
  console.log('complete');
});