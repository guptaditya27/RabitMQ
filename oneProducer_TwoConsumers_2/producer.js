const amqp=require("amqplib");
async function sendMAil(){
    try {
        const connection=await amqp.connect("amqp://localhost");
        const channel=await connection.createChannel();
        const exchange="mail_exchange";
        const routingKeyforSubs= 'send_mail_to_subscribed_users';
        const routingKeyforusers="send_mail_to_users";

        const message={
            to:"Fuckmedaddy@gmail.com",
            from:"adgupta285@gmail.com",
            subject:"Time Pass Party ",
            body:`  ChUt dekhega to Paise de Subscribe my Page
                    For You Lund Ka Review Dm Your Dick Pic 
                    Your's Angelina Jolly !!
            !!`

        };

        await channel.assertExchange(exchange,"direct",{durable:true});

        await channel.assertQueue("subscribed_mail_queue", { durable: true });
        await channel.assertQueue('user_mail_queue', { durable: true });


        // need to bind our queues with exchange 
        await channel.bindQueue(
          'subscribed_mail_queue',
          exchange,
          routingKeyforSubs
        );

        await channel.bindQueue(
          'user_mail_queue', // queue ka naam
          exchange, //exchange ka naam
          routingKeyforusers // binding key / routing key
        );        
        const messageBuffer = Buffer.from(JSON.stringify(message));
        //channel.publish(exchange, routingKeyforSubs, messageBuffer);
        channel.publish(exchange, routingKeyforusers, messageBuffer);
        console.log("mail data sent :- ",message);
        setTimeout(()=>{
            connection.close();
        },500);
    } catch (error) {
        console.log(error);
    }
}
sendMAil();