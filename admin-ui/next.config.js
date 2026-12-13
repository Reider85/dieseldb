/** @type {import('next').NextConfig} */
const nextConfig = {
  async rewrites() {
    const target = process.env.DIESEL_API_TARGET || 'http://localhost:9090';
    return [
      {
        source: '/api/:path*',
        destination: `${target}/api/:path*`,
      },
    ];
  },
};

module.exports = nextConfig;
